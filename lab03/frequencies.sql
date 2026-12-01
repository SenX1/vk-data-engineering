
        SELECT
            p.skills[a] AS skill1,
            count(*) AS vacancies
        FROM php p
        CROSS JOIN range(1, len(p.skills) + 1) x(a)
        GROUP BY ALL
        ORDER BY skill1
    ;


        SELECT
            p.skills[a] AS skill1,
            p.skills[b] AS skill2,
            count(*) AS vacancies
        FROM php p
        CROSS JOIN range(1, len(p.skills) + 1) x(a)
        CROSS JOIN range(a + 1, len(p.skills) + 1) y(b)
        GROUP BY ALL
        ORDER BY skill1, skill2
    ;


        SELECT
            p.skills[a] AS skill1,
            p.skills[b] AS skill2,
            p.skills[c] AS skill3,
            count(*) AS vacancies
        FROM php p
        CROSS JOIN range(1, len(p.skills) + 1) x(a)
        CROSS JOIN range(a + 1, len(p.skills) + 1) y(b)
        CROSS JOIN range(b + 1, len(p.skills) + 1) z(c)
        GROUP BY ALL
        ORDER BY skill1, skill2, skill3
    ;