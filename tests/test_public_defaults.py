import unittest
from index_research import ASSETS, default_portfolio_state


class PublicDefaultsTests(unittest.TestCase):
    def test_new_install_has_no_portfolio_or_personal_transactions(self):
        state = default_portfolio_state()
        self.assertEqual(state["cash"], {"us": 0.0, "cn": 0.0})
        self.assertEqual(state["holdings"], {s: 0.0 for s in ASSETS})
        self.assertEqual(state["transactions"], [])
