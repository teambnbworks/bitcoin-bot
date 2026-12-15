import json
import unittest
from pathlib import Path


class DossierDataTests(unittest.TestCase):
    def test_dossier_has_provenance_and_audit_labels(self):
        path = Path(__file__).resolve().parents[1] / "data" / "btc_deep_research_dossier_2026-12-15.json"
        dossier = json.loads(path.read_text(encoding="utf-8"))
        self.assertEqual(dossier["source_type"], "user_supplied_research")
        self.assertEqual(dossier["verification_status"], "unverified_pending_source_checks")
        self.assertTrue(dossier["important_note"])
        self.assertTrue(dossier["historical_eras"])
        self.assertTrue(dossier["cycle_drawdowns"])
        self.assertTrue(dossier["truth_audit"]["handling_rules"])


if __name__ == "__main__":
    unittest.main()
