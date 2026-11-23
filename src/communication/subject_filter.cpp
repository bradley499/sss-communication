#include "communication/subject_filter.hpp"

#include <stdexcept>

namespace sss::communication
{
    SubjectFilter::SubjectFilter()
        : m_allowed_subjects(),
          m_disallowed_subjects(),
          m_strict(false)
    {
    }

    SubjectFilter::SubjectFilter(std::vector<std::string> const &allowed_subjects, std::vector<std::string> const &disallowed_subjects)
        : m_allowed_subjects(allowed_subjects),
          m_disallowed_subjects(disallowed_subjects),
          m_strict(false)
    {
        if (!this->m_allowed_subjects.empty() && !this->m_disallowed_subjects.empty())
            throw std::invalid_argument("allow and disallow cannot coexist within the same limit scope");
    }

    SubjectFilter::~SubjectFilter()
    {
    }

    bool SubjectFilter::is_allowed(std::string_view const subject) const noexcept
    {
        if (!this->m_disallowed_subjects.empty())
        {
            for (std::string const &disallowed_subject : this->m_disallowed_subjects)
                if (subject == disallowed_subject)
                    return false;
            return true;
        }

        if (!this->m_allowed_subjects.empty())
        {
            for (std::string const &allowed_subject : this->m_allowed_subjects)
                if (subject == allowed_subject)
                    return true;
            return false;
        }

        return true;
    }

    bool SubjectFilter::has_restrictions() const noexcept
    {
        return (!this->m_allowed_subjects.empty() || !this->m_disallowed_subjects.empty());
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
