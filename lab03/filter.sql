
        CREATE TEMP TABLE php AS
        SELECT *,
            list_sort(
                list_distinct(
                    list_filter(
                        list_transform(
                            string_split(coalesce(key_skills, ''), ';'),
                            lambda skill: lower(trim(skill))
                        ),
                        lambda skill: skill <> ''
                    )
                )
            ) AS skills
        FROM raw
        WHERE role = 'Программист, разработчик'
          AND regexp_matches(lower(name), $pattern$(^|[^a-zа-яё0-9])php([0-9]+(\.[0-9]+)*)?([^a-zа-яё0-9]|$)$pattern$)
    ;
