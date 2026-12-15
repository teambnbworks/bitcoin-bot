import unittest

from backend.app.collectors import _classify_event, _sentiment


class EventClassificationTests(unittest.TestCase):
    def test_fed_rate_decision_is_monetary_policy(self):
        category, relevance, severity, keywords = _classify_event(
            "Federal Reserve announces interest rate decision",
            "The FOMC released its monetary policy statement.",
        )
        self.assertEqual(category, "monetary_policy")
        self.assertGreater(relevance, 0)
        self.assertTrue(keywords)

    def test_security_incident_has_high_severity(self):
        category, relevance, severity, _ = _classify_event(
            "Bitcoin exchange reports security breach",
            "A crypto exchange confirmed a hack.",
        )
        self.assertEqual(category, "security_incident")
        self.assertEqual(severity, "high")

    def test_unrelated_story_is_general(self):
        category, relevance, severity, _ = _classify_event(
            "Local sports club announces new coach",
            "The season starts next month.",
        )
        self.assertEqual(category, "general")
        self.assertEqual(relevance, 0)

    def test_sentiment_is_only_a_simple_label(self):
        self.assertEqual(_sentiment("Bitcoin adoption rally", ""), "positive")
        self.assertEqual(_sentiment("Crypto exchange hack", ""), "negative")


if __name__ == "__main__":
    unittest.main()
