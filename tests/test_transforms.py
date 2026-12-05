import unittest
from datetime import datetime
from zoneinfo import ZoneInfo

from processing.calibrate_thresholds import summarize_scores
from processing.transforms import (
    COMPUTED_DELAY_BOUNDS_SECS,
    MIN_BUCKET_OBSERVATIONS,
    PREFIX_DELAY_BOUNDS_SECS,
    classify_alert_level,
    classify_weather,
    compute_congestion_score,
    compute_demand_intensity,
    compute_predicted_delay_mins,
    compute_service_deficit,
    haversine_meters,
    next_hour_slot,
    normalize_station_name,
    normalize_stop_id,
    spark_day_of_week,
)


class TransformTests(unittest.TestCase):
    def test_normalize_stop_id_strips_direction(self):
        self.assertEqual(normalize_stop_id("127N"), "127")
        self.assertEqual(normalize_stop_id("127S"), "127")
        self.assertEqual(normalize_stop_id(" L06 "), "L06")

    def test_normalize_station_name(self):
        self.assertEqual(normalize_station_name("Times Sq-42 St"), "times sq 42 st")
        self.assertEqual(normalize_station_name("Jay St-MetroTech"), "jay st metrotech")

    def test_haversine_meters(self):
        self.assertLess(haversine_meters(40.7558, -73.9878, 40.7558, -73.9878), 0.1)
        self.assertGreater(haversine_meters(40.7558, -73.9878, 40.7527, -73.9772), 900)

    def test_weather_bucket(self):
        self.assertEqual(classify_weather(0.0, 0.0), "clear")
        self.assertEqual(classify_weather(0.2, 0.0), "rain")
        self.assertEqual(classify_weather(0.2, 0.2), "snow")

    def test_service_deficit(self):
        self.assertEqual(compute_service_deficit(30), 0.0)
        self.assertAlmostEqual(compute_service_deficit(180), 0.5)
        self.assertEqual(compute_service_deficit(600), 1.0)

    def test_demand_and_score(self):
        self.assertEqual(compute_demand_intensity(50, 0), 0.0)
        self.assertAlmostEqual(compute_demand_intensity(50, 100), 0.5)
        self.assertAlmostEqual(compute_congestion_score(0.6, 0.5), 0.3)

    def test_predicted_delay_and_alert(self):
        self.assertAlmostEqual(compute_predicted_delay_mins(180, 0.5), 4.5)
        self.assertEqual(classify_alert_level(0.1), "NORMAL")
        self.assertEqual(classify_alert_level(0.2), "MODERATE")
        self.assertEqual(classify_alert_level(0.5), "SEVERE")
        self.assertEqual(classify_alert_level(0.1999), "NORMAL")
        self.assertEqual(classify_alert_level(0.4999), "MODERATE")
        self.assertEqual(classify_alert_level(1.0), "SEVERE")

    def test_delay_bounds_are_ordered_and_prefix_is_tighter(self):
        for lo, hi in (COMPUTED_DELAY_BOUNDS_SECS, PREFIX_DELAY_BOUNDS_SECS):
            self.assertLess(lo, 0)
            self.assertGreater(hi, 0)
        self.assertGreaterEqual(PREFIX_DELAY_BOUNDS_SECS[0], COMPUTED_DELAY_BOUNDS_SECS[0])
        self.assertLessEqual(PREFIX_DELAY_BOUNDS_SECS[1], COMPUTED_DELAY_BOUNDS_SECS[1])
        self.assertGreaterEqual(MIN_BUCKET_OBSERVATIONS, 1)

    def test_summarize_scores_counts_levels_and_skips_missing(self):
        summary = summarize_scores([0.0] * 90 + [0.25] * 6 + [0.6] * 4 + [None, float("nan")])
        self.assertEqual(summary["count"], 100)
        self.assertAlmostEqual(summary["moderate_share"], 0.06)
        self.assertAlmostEqual(summary["severe_share"], 0.04)
        self.assertEqual(summary["findings"], ["Alert shares are in a plausible range for the sample."])

    def test_summarize_scores_flags_thresholds_that_alert_too_often(self):
        summary = summarize_scores([0.0] * 60 + [0.3] * 20 + [0.7] * 20)
        self.assertEqual(len(summary["findings"]), 2)
        self.assertTrue(any("SEVERE_THRESHOLD" in f for f in summary["findings"]))
        self.assertTrue(any("MODERATE_THRESHOLD" in f for f in summary["findings"]))

    def test_summarize_scores_handles_no_rows(self):
        self.assertEqual(summarize_scores([None])["count"], 0)


    def test_spark_day_of_week_matches_spark_numbering(self):
        nyc = ZoneInfo("America/New_York")
        self.assertEqual(spark_day_of_week(datetime(2026, 11, 8, 12, tzinfo=nyc)), 1)   # Sunday
        self.assertEqual(spark_day_of_week(datetime(2026, 11, 9, 12, tzinfo=nyc)), 2)   # Monday
        self.assertEqual(spark_day_of_week(datetime(2026, 11, 11, 12, tzinfo=nyc)), 4)  # Wednesday
        self.assertEqual(spark_day_of_week(datetime(2026, 11, 14, 12, tzinfo=nyc)), 7)  # Saturday

    def test_next_hour_slot_rolls_over_midnight(self):
        nyc = ZoneInfo("America/New_York")
        self.assertEqual(next_hour_slot(datetime(2026, 11, 9, 8, 30, tzinfo=nyc)), (9, 2))
        # Monday 23:30 -> Tuesday 00:00
        self.assertEqual(next_hour_slot(datetime(2026, 11, 9, 23, 30, tzinfo=nyc)), (0, 3))
        # Saturday 23:10 -> Sunday 00:00
        self.assertEqual(next_hour_slot(datetime(2026, 11, 14, 23, 10, tzinfo=nyc)), (0, 1))

    def test_next_hour_slot_converts_utc_to_nyc(self):
        utc = ZoneInfo("UTC")
        # 2026-11-10 03:30 UTC is Monday 22:30 NYC (EST) -> next slot is 23:00 Monday
        self.assertEqual(next_hour_slot(datetime(2026, 11, 10, 3, 30, tzinfo=utc)), (23, 2))


if __name__ == "__main__":
    unittest.main()
