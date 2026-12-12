"""Local checks for chunk coverage and the answer aggregation contract."""

import unittest

from model import chunks, merge_formats, output_schema


class ModelContractTests(unittest.TestCase):
    def test_chunks_preserve_all_characters_and_the_tail(self):
        text = "0123456789" * 19 + "TAIL"
        parts = chunks(text, size=47, overlap=9)
        restored = parts[0] + "".join(part[9:] for part in parts[1:])
        self.assertEqual(restored, text)
        self.assertTrue(parts[-1].endswith("TAIL"))
        self.assertTrue(all(len(part) <= 47 for part in parts))

    def test_empty_and_short_descriptions(self):
        self.assertEqual(chunks("", size=47, overlap=9), [""])
        self.assertEqual(chunks("Short", size=47, overlap=9), ["Short"])

    def test_invalid_overlap_is_rejected(self):
        with self.assertRaises(ValueError):
            chunks("description", size=10, overlap=10)

    def test_merge_prioritizes_explicit_flexible_work(self):
        self.assertEqual(merge_formats(["офис", "не указано"]), "офис")
        self.assertEqual(merge_formats(["офис", "удалённо"]), "удалённо")
        self.assertEqual(merge_formats(["гибрид", "удалённо"]), "гибрид")
        self.assertEqual(merge_formats(["не указано"]), "не указано")

    def test_schema_has_only_the_requested_fields(self):
        schema = output_schema(("work_format",))
        self.assertEqual(set(schema["properties"]), {"work_format"})
        self.assertFalse(schema["additionalProperties"])


if __name__ == "__main__":
    unittest.main()
