#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace sss::communication
{
    class CompiledSubjectMatcher;

    /**
     * @brief Identifies the active filtering mode enforced by a SubjectFilter instance.
     */
    enum class SubjectFilterMode : uint8_t
    {
        /**
         * @brief Permit all subjects without matching restrictions.
         */
        PERMISSIVE = 0U,

        /**
         * @brief Permit only subjects that match the compiled allow pattern.
         */
        ALLOW = 1U,

        /**
         * @brief Reject subjects that match the compiled disallow pattern and permit all others.
         */
        DISALLOW = 2U
    };

    /**
     * @brief Single subject matching rule specifying either an exact literal or a regular expression.
     */
    struct SubjectFilterRule
    {
        /**
         * @brief Literal subject string or regular expression pattern body.
         */
        std::string pattern{};

        /**
         * @brief True when pattern is a regular expression; false for exact literal equality.
         */
        bool is_regex{false};
    };

    /**
     * @brief Validates subject acceptance against configured allow or disallow literal and regex rules.
     */
    class SubjectFilter
    {
    private:
        /**
         * @brief Shared immutable compiled matcher shared across copied filter instances.
         */
        std::shared_ptr<CompiledSubjectMatcher const> m_compiled_matcher;

        /**
         * @brief Active matching direction mode (permissive, allowlist, or disallowlist).
         */
        SubjectFilterMode m_mode;

        /**
         * @brief Require chunk zero before passing frames onwards.
         */
        bool m_strict;

    public:
        /**
         * @brief Construct an empty subject filter that permits all subjects.
         */
        explicit SubjectFilter() noexcept;

        /**
         * @brief Construct a subject filter with explicit allow and disallow literal subject lists.
         * @param allowed_subjects Vector of permitted non-empty exact literal subject strings.
         * @param disallowed_subjects Vector of forbidden non-empty exact literal subject strings.
         * @throws std::invalid_argument If both lists contain entries or any pattern is empty.
         */
        explicit SubjectFilter(std::vector<std::string> const &allowed_subjects, std::vector<std::string> const &disallowed_subjects);

        /**
         * @brief Construct a subject filter with explicit allow and disallow structured rules.
         * @param allowed_rules Vector of permitted non-empty literal or regular expression rules.
         * @param disallowed_rules Vector of forbidden non-empty literal or regular expression rules.
         * @throws std::invalid_argument If both lists contain entries or any rule has empty or invalid syntax.
         */
        explicit SubjectFilter(std::vector<SubjectFilterRule> const &allowed_rules, std::vector<SubjectFilterRule> const &disallowed_rules);

        /**
         * @brief Copy-construct a subject filter sharing the compiled matcher.
         * @param other Source subject filter instance.
         */
        SubjectFilter(SubjectFilter const &other) noexcept;

        /**
         * @brief Move-construct a subject filter.
         * @param other Source subject filter instance.
         */
        SubjectFilter(SubjectFilter &&other) noexcept;

        /**
         * @brief Copy-assign a subject filter sharing the compiled matcher.
         * @param other Source subject filter instance.
         * @returns Reference to this filter.
         */
        SubjectFilter &operator=(SubjectFilter const &other) noexcept;

        /**
         * @brief Move-assign a subject filter.
         * @param other Source subject filter instance.
         * @returns Reference to this filter.
         */
        SubjectFilter &operator=(SubjectFilter &&other) noexcept;

        /**
         * @brief Destroy subject filter.
         */
        ~SubjectFilter();

        /**
         * @brief Validate whether a given subject is accepted by this filter.
         * @param subject Subject string view to evaluate.
         * @returns True if accepted, false if rejected.
         */
        [[nodiscard]] bool is_allowed(std::string_view const subject) const noexcept;

        /**
         * @brief Check whether this filter has active restriction rules.
         * @returns True if allow or disallow lists are configured, false otherwise.
         */
        [[nodiscard]] bool has_restrictions() const noexcept;

        /**
         * @brief Check whether this filter enforces strict passing mode.
         * @returns True if strict passing mode is active, false otherwise.
         */
        [[nodiscard]] bool is_strict() const noexcept;

        /**
         * @brief Set strict passing mode state.
         * @param strict True to enable strict passing mode, false otherwise.
         */
        void set_strict(bool const strict) noexcept;
    };
} // namespace sss::communication
