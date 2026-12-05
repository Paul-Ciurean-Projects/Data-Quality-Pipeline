import unittest
from produce import records
from decimal import Decimal
class ProducerTests(unittest.TestCase):
    def test_clean(self):
        rows=records('clean'); self.assertEqual(len(rows),501); self.assertEqual(len({r['transaction_id'] for r in rows}),501); self.assertTrue(all(r['sale_price']>0 for r in rows)); self.assertEqual(sum(type(r['sale_price']) is int for r in rows),9)
    def test_invalid(self):
        r=records('invalid'); self.assertEqual(len(r),6); self.assertEqual(r[0]['transaction_id'],'TXN-0001'); self.assertIsNone(r[1]['vehicle_id']); self.assertIsNone(r[2]['sale_price']); self.assertLess(r[3]['sale_price'],0); self.assertEqual(r[4]['currency'],'USD')
    def test_recovery(self):
        r=records('clean')+records('corrected'); self.assertEqual(len({x['transaction_id'] for x in r}),507); self.assertEqual(sum(Decimal(str(x['sale_price'])) for x in r),Decimal('9440834.34'))
