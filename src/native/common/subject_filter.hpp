#pragma once

#include <string>
#include <string_view>
#include <vector>

namespace sss::communication
{
    /**
     * @brief Validates subject acceptance against configured allow and disallow lists.
     */
    class SubjectFilter
    {
    private:
        /**
         * @brief Allowed subject identifiers. If populated, only these subjects are accepted.
         */
        std::vector<std::string> m_allowed_subjects;

        /**
         * @brief Disallowed subject identifiers. If populated, these subjects are rejected.
         */
        std::vector<std::string> m_disallowed_subjects;

        /**
         * @brief Require chunk zero before passing frames onwards.
         */
        bool m_strict;

    public:
        /**
         * @brief Construct an empty subject filter that permits all subjects.
         */
        explicit SubjectFilter();

        /**
         * @brief Construct a subject filter with explicit allow and disallow lists.
         * @param allowed_subjects Vector of permitted subject strings.
         * @param disallowed_subjects Vector of forbidden subject strings.
         * @throws std::invalid_argument If both allow and disallow lists contain entries.
         */
        explicit SubjectFilter(std::vector<std::string> const &allowed_subjects, std::vector<std::string> const &disallowed_subjects);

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
