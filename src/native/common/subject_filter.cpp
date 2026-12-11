#include "common/subject_filter.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#define PCRE2_CODE_UNIT_WIDTH 8
#include <pcre2.h>

namespace sss::communication
{
    namespace
    {
        /**
         * @brief Fixed buffer capacity in bytes for formatting PCRE2 compilation error messages.
         */
        constexpr std::size_t PCRE2_ERROR_BUFFER_SIZE = 256U;

        /**
         * @brief Maximum backtracking match steps permitted per subject evaluation.
         */
        constexpr uint32_t MAXIMUM_REGEX_MATCH_LIMIT = 10000U;

        /**
         * @brief Maximum recursion depth permitted per subject evaluation.
         */
        constexpr uint32_t MAXIMUM_REGEX_DEPTH_LIMIT = 1000U;

        /**
         * @brief Base PCRE2 compilation flags supporting full-byte dot, UTF-8, invalid UTF tolerance, and duplicate named groups.
         */
        constexpr uint32_t BASE_REGEX_COMPILE_OPTIONS = (PCRE2_DOTALL | PCRE2_UTF | PCRE2_MATCH_INVALID_UTF | PCRE2_DUPNAMES);

        /**
         * @brief Owning pointer alias for PCRE2 compiled pattern objects.
         */
        using Pcre2CodeHandle = std::unique_ptr<pcre2_code, decltype(&pcre2_code_free)>;

        /**
         * @brief Owning pointer alias for PCRE2 per-thread match workspace objects.
         */
        using Pcre2MatchDataHandle = std::unique_ptr<pcre2_match_data, decltype(&pcre2_match_data_free)>;

        /**
         * @brief Owning pointer alias for PCRE2 per-thread bounded match context objects.
         */
        using Pcre2MatchContextHandle = std::unique_ptr<pcre2_match_context, decltype(&pcre2_match_context_free)>;

        /**
         * @brief Attempt PCRE2 compilation without throwing, reporting error details via output parameters.
         * @param pattern_text PCRE2 pattern string to compile.
         * @param extra_options Additional PCRE2 compile option flags combined with BASE_REGEX_COMPILE_OPTIONS.
         * @param error_number_output Output parameter receiving PCRE2 error code on failure.
         * @param error_offset_output Output parameter receiving pattern byte offset on failure.
         * @returns Owning Pcre2CodeHandle, or nullptr if compilation failed.
         */
        [[nodiscard]] Pcre2CodeHandle try_compile_pcre2_pattern(std::string const &pattern_text, uint32_t const extra_options, int &error_number_output, PCRE2_SIZE &error_offset_output) noexcept
        {
            pcre2_code *const raw_code = pcre2_compile(reinterpret_cast<PCRE2_SPTR8>(pattern_text.data()), static_cast<PCRE2_SIZE>(pattern_text.size()), (BASE_REGEX_COMPILE_OPTIONS | extra_options), &error_number_output, &error_offset_output, nullptr);
            return Pcre2CodeHandle(raw_code, &pcre2_code_free);
        }

        /**
         * @brief Compile a PCRE2 pattern string and throw std::invalid_argument on syntax errors.
         * @param pattern_text PCRE2 pattern string to compile.
         * @param extra_options Additional PCRE2 compile option flags combined with BASE_REGEX_COMPILE_OPTIONS.
         * @returns Owning Pcre2CodeHandle holding the compiled bytecode.
         * @throws std::invalid_argument If PCRE2 rejects the pattern syntax.
         */
        [[nodiscard]] Pcre2CodeHandle compile_pcre2_pattern(std::string const &pattern_text, uint32_t const extra_options = 0U)
        {
            int error_number = 0;
            PCRE2_SIZE error_offset = 0U;
            Pcre2CodeHandle compiled_code = try_compile_pcre2_pattern(pattern_text, extra_options, error_number, error_offset);
            if (compiled_code == nullptr)
            {
                PCRE2_UCHAR8 error_buffer[PCRE2_ERROR_BUFFER_SIZE]{};
                (void)pcre2_get_error_message(error_number, error_buffer, sizeof(error_buffer));
                throw std::invalid_argument("Invalid subject filter regular expression at offset " + std::to_string(error_offset) + ": " + std::string(reinterpret_cast<char const *>(error_buffer)));
            }

            return compiled_code;
        }

        /**
         * @brief Allocate and configure a PCRE2 match context with bounded backtracking and recursion limits.
         * @returns Owning Pcre2MatchContextHandle, or nullptr on allocation failure.
         */
        [[nodiscard]] Pcre2MatchContextHandle create_bounded_match_context() noexcept
        {
            Pcre2MatchContextHandle match_context(pcre2_match_context_create(nullptr), &pcre2_match_context_free);
            if (match_context == nullptr)
                return match_context;

            (void)pcre2_set_match_limit(match_context.get(), MAXIMUM_REGEX_MATCH_LIMIT);
            (void)pcre2_set_depth_limit(match_context.get(), MAXIMUM_REGEX_DEPTH_LIMIT);
            return match_context;
        }

        /**
         * @brief Convert plain subject strings into exact literal SubjectFilterRule entries.
         * @param subjects Vector of exact literal subject strings.
         * @returns Vector of literal SubjectFilterRule entries.
         */
        [[nodiscard]] std::vector<SubjectFilterRule> make_literal_rules(std::vector<std::string> const &subjects)
        {
            std::vector<SubjectFilterRule> rules;
            rules.reserve(subjects.size());
            for (std::string const &subject : subjects)
                rules.push_back(SubjectFilterRule{subject, false});
            return rules;
        }

        /**
         * @brief Validate rules and construct a literal fast-path plus optional joined PCRE2 JIT matcher.
         * @param rules Vector of literal or regular expression rules.
         * @returns Immutable CompiledSubjectMatcher holding sorted literals and optional compiled regex matcher.
         * @throws std::invalid_argument If any rule is empty or fails PCRE2 syntax validation.
         */
        [[nodiscard]] std::shared_ptr<CompiledSubjectMatcher const> build_compiled_matcher(std::vector<SubjectFilterRule> const &rules);
    } // namespace

    /**
     * @brief Immutable holder for sorted literal lookup and optional startup-compiled PCRE2 JIT regex matching.
     */
    class CompiledSubjectMatcher
    {
    private:
        /**
         * @brief Lexically sorted unique literal subjects evaluated before invoking PCRE2.
         */
        std::vector<std::string> m_sorted_literals;

        /**
         * @brief Owning PCRE2 compiled pattern bytecode handle, or nullptr when only literals exist.
         */
        Pcre2CodeHandle m_code;

        /**
         * @brief True when PCRE2 JIT machine code generation succeeded for m_code.
         */
        bool m_jit_compiled;

    public:
        /**
         * @brief Construct an immutable matcher from sorted literal subjects and an optional compiled PCRE2 code handle.
         * @param sorted_literals Deduplicated lexically sorted exact literal subject strings.
         * @param compiled_code Owning compiled PCRE2 code object, or nullptr when only literals exist.
         * @param jit_compiled True when JIT compilation succeeded.
         */
        explicit CompiledSubjectMatcher(std::vector<std::string> sorted_literals, Pcre2CodeHandle compiled_code, bool const jit_compiled) noexcept
            : m_sorted_literals(std::move(sorted_literals)),
              m_code(std::move(compiled_code)),
              m_jit_compiled(jit_compiled)
        {
        }

        /**
         * @brief Destroy compiled subject matcher.
         */
        ~CompiledSubjectMatcher() = default;

        /**
         * @brief Disallow copy construction because compiled code handles are uniquely owned.
         */
        CompiledSubjectMatcher(CompiledSubjectMatcher const &) = delete;

        /**
         * @brief Disallow copy assignment because compiled code handles are uniquely owned.
         */
        CompiledSubjectMatcher &operator=(CompiledSubjectMatcher const &) = delete;

        /**
         * @brief Check whether subject matches any configured exact literal rule via binary search.
         * @param subject Subject string view to evaluate.
         * @returns True when subject matches one of m_sorted_literals exactly.
         */
        [[nodiscard]] bool matches_literal(std::string_view const subject) const noexcept
        {
            auto const iterator = std::lower_bound(this->m_sorted_literals.begin(), this->m_sorted_literals.end(), subject,
                                                   [](std::string const &candidate, std::string_view const target) noexcept
                                                   {
                                                       return (std::string_view(candidate) < target);
                                                   });
            return ((iterator != this->m_sorted_literals.end()) && (std::string_view(*iterator) == subject));
        }

        /**
         * @brief Access underlying compiled PCRE2 code pointer.
         * @returns Raw constant PCRE2 code pointer, or nullptr when literal-only.
         */
        [[nodiscard]] pcre2_code const *code() const noexcept
        {
            return this->m_code.get();
        }

        /**
         * @brief Check whether JIT machine code is available for matching.
         * @returns True when pcre2_jit_match can execute this matcher.
         */
        [[nodiscard]] bool is_jit_compiled() const noexcept
        {
            return this->m_jit_compiled;
        }
    };

    namespace
    {
        std::shared_ptr<CompiledSubjectMatcher const> build_compiled_matcher(std::vector<SubjectFilterRule> const &rules)
        {
            std::vector<std::string> sorted_literals;
            std::vector<std::string> regex_branches;

            for (SubjectFilterRule const &rule : rules)
            {
                if (rule.pattern.empty())
                    throw std::invalid_argument("Subject filter pattern cannot be empty");

                if (!rule.is_regex)
                {
                    sorted_literals.push_back(rule.pattern);
                    continue;
                }

                (void)compile_pcre2_pattern(rule.pattern, (PCRE2_ANCHORED | PCRE2_ENDANCHORED));

                std::string wrapped_branch = "(?:" + rule.pattern + ")";
                int probe_error = 0;
                PCRE2_SIZE probe_offset = 0U;
                if (try_compile_pcre2_pattern(wrapped_branch, 0U, probe_error, probe_offset) == nullptr)
                {
                    wrapped_branch = "(?:" + rule.pattern + "\n)";
                    (void)compile_pcre2_pattern(wrapped_branch, 0U);
                }

                regex_branches.push_back(std::move(wrapped_branch));
            }

            std::sort(sorted_literals.begin(), sorted_literals.end());
            sorted_literals.erase(std::unique(sorted_literals.begin(), sorted_literals.end()), sorted_literals.end());

            if (regex_branches.empty())
                return std::make_shared<CompiledSubjectMatcher>(std::move(sorted_literals), Pcre2CodeHandle(nullptr, &pcre2_code_free), false);

            std::string joined_pattern = "\\A(?|";
            for (std::size_t branch_index = 0U; branch_index < regex_branches.size(); ++branch_index)
            {
                if (branch_index > 0U)
                    joined_pattern.push_back('|');
                joined_pattern.append(regex_branches[branch_index]);
            }
            joined_pattern.append(")\\z");

            Pcre2CodeHandle compiled_code = compile_pcre2_pattern(joined_pattern, 0U);
            bool const jit_compiled = (pcre2_jit_compile(compiled_code.get(), PCRE2_JIT_COMPLETE) == 0);
            return std::make_shared<CompiledSubjectMatcher>(std::move(sorted_literals), std::move(compiled_code), jit_compiled);
        }
    } // namespace

    SubjectFilter::SubjectFilter() noexcept
        : m_compiled_matcher(nullptr),
          m_mode(SubjectFilterMode::PERMISSIVE),
          m_strict(false)
    {
    }

    SubjectFilter::SubjectFilter(std::vector<std::string> const &allowed_subjects, std::vector<std::string> const &disallowed_subjects)
        : SubjectFilter(make_literal_rules(allowed_subjects), make_literal_rules(disallowed_subjects))
    {
    }

    SubjectFilter::SubjectFilter(std::vector<SubjectFilterRule> const &allowed_rules, std::vector<SubjectFilterRule> const &disallowed_rules)
        : m_compiled_matcher(nullptr),
          m_mode(SubjectFilterMode::PERMISSIVE),
          m_strict(false)
    {
        if (!allowed_rules.empty() && !disallowed_rules.empty())
            throw std::invalid_argument("allow and disallow cannot coexist within the same limit scope");

        if (!disallowed_rules.empty())
        {
            this->m_compiled_matcher = build_compiled_matcher(disallowed_rules);
            this->m_mode = SubjectFilterMode::DISALLOW;
        }
        else if (!allowed_rules.empty())
        {
            this->m_compiled_matcher = build_compiled_matcher(allowed_rules);
            this->m_mode = SubjectFilterMode::ALLOW;
        }
    }

    SubjectFilter::SubjectFilter(SubjectFilter const &other) noexcept = default;

    SubjectFilter::SubjectFilter(SubjectFilter &&other) noexcept = default;

    SubjectFilter &SubjectFilter::operator=(SubjectFilter const &other) noexcept = default;

    SubjectFilter &SubjectFilter::operator=(SubjectFilter &&other) noexcept = default;

    SubjectFilter::~SubjectFilter() = default;

    bool SubjectFilter::is_allowed(std::string_view const subject) const noexcept
    {
        if ((this->m_mode == SubjectFilterMode::PERMISSIVE) || (this->m_compiled_matcher == nullptr))
            return true;

        if (this->m_compiled_matcher->matches_literal(subject))
            return (this->m_mode == SubjectFilterMode::ALLOW);

        if (this->m_compiled_matcher->code() == nullptr)
            return (this->m_mode == SubjectFilterMode::DISALLOW);

        thread_local Pcre2MatchDataHandle match_data(pcre2_match_data_create(1U, nullptr), &pcre2_match_data_free);
        thread_local Pcre2MatchContextHandle match_context(create_bounded_match_context());
        if ((match_data == nullptr) || (match_context == nullptr))
            return false;

        PCRE2_SPTR8 const subject_pointer = reinterpret_cast<PCRE2_SPTR8>((subject.data() != nullptr) ? subject.data() : "");
        PCRE2_SIZE const subject_length = static_cast<PCRE2_SIZE>(subject.size());

        int match_result = PCRE2_ERROR_NOMATCH;
        if (this->m_compiled_matcher->is_jit_compiled())
            match_result = pcre2_jit_match(this->m_compiled_matcher->code(), subject_pointer, subject_length, 0U, 0U, match_data.get(), match_context.get());
        else
            match_result = pcre2_match(this->m_compiled_matcher->code(), subject_pointer, subject_length, 0U, 0U, match_data.get(), match_context.get());

        if (match_result >= 0)
            return (this->m_mode == SubjectFilterMode::ALLOW);

        if (match_result == PCRE2_ERROR_NOMATCH)
            return (this->m_mode == SubjectFilterMode::DISALLOW);

        return false;
    }

    bool SubjectFilter::has_restrictions() const noexcept
    {
        return (this->m_mode != SubjectFilterMode::PERMISSIVE);
    }

    bool SubjectFilter::is_strict() const noexcept
    {
        return this->m_strict;
    }

    void SubjectFilter::set_strict(bool const strict) noexcept
    {
        this->m_strict = strict;
    }
} // namespace sss::communication
