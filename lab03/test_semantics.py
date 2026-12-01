import unittest
import collections
from mapreduce import mapper
from analyze import salary


class SemanticsTest(unittest.TestCase):
    def test_variant_and_duplicate_skills(self):
        base = {
            "name": "PHP-разработчик",
            "role": "Программист, разработчик",
            "area": "Москва",
            "key_skills": " PHP;php ;SQL; Linux; ",
        }
        other = {**base, "name": "PHP analyst", "role": "Аналитик"}
        false_token = {**base, "name": "XPHP developer"}
        counter, n, ws, expected, _ = mapper([base, other, false_token])
        self.assertEqual((n, ws), (1, 1))
        self.assertEqual(expected, [3, 3, 1])
        self.assertEqual(counter[(3, "linux", "php", "sql")], 1)

    def test_salary_rules(self):
        row = {
            "currency": "RUR",
            "gross": "false",
            "salary_from": "100000",
            "salary_to": "200000",
        }
        self.assertEqual(salary(row, collections.Counter()), 150000)
        self.assertEqual(
            salary({**row, "salary_to": ""}, collections.Counter()), 100000
        )
        for override in [
            {"gross": "true"},
            {"currency": "USD"},
            {"salary_to": "50000"},
            {"salary_from": "-10"},
            {"salary_from": "", "salary_to": ""},
        ]:
            self.assertIsNone(salary({**row, **override}, collections.Counter()))


if __name__ == "__main__":
    unittest.main()
