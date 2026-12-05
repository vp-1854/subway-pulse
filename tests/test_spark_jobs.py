import importlib.util
import unittest


@unittest.skipIf(importlib.util.find_spec("pyspark") is None, "pyspark is not installed")
class SparkJobTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from processing.spark_utils import get_spark

        cls.spark = get_spark("subway-pulse-unit-tests")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_clean_weather_daily_bucket(self):
        from processing.clean_weather import clean_weather_dataframe

        df = self.spark.createDataFrame(
            [
                {"DATE": "2024-01-01", "PRCP": "0.00", "SNOW": "0.00", "TMAX": "45", "TMIN": "35"},
                {"DATE": "2024-01-02", "PRCP": "0.25", "SNOW": "0.00", "TMAX": "42", "TMIN": "33"},
                {"DATE": "2024-01-03", "PRCP": "0.05", "SNOW": "0.30", "TMAX": "30", "TMIN": "20"},
            ]
        )
        rows = {str(row.date): row.weather_bucket for row in clean_weather_dataframe(df).collect()}
        self.assertEqual(rows["2024-01-01"], "clear")
        self.assertEqual(rows["2024-01-02"], "rain")
        self.assertEqual(rows["2024-01-03"], "snow")

    def test_clean_ridership_uses_nyc_local_time(self):
        from processing.clean_ridership import clean_ridership_dataframe

        # 8 PM Sunday in New York is already Monday 01:00 UTC; the baseline keys must stay on the local clock.
        df = self.spark.createDataFrame(
            [
                {
                    "transit_timestamp": "2026-01-04T20:00:00.000",
                    "transit_mode": "subway",
                    "station_complex_id": "611",
                    "station_complex": "Times Sq-42 St",
                    "ridership": "100",
                },
                {
                    "transit_timestamp": "2026-01-04T20:00:00.000",
                    "transit_mode": "subway",
                    "station_complex_id": "611",
                    "station_complex": "Times Sq-42 St",
                    "ridership": "50",
                },
            ]
        )
        row = clean_ridership_dataframe(df).collect()[0]
        self.assertEqual(str(row.date), "2026-01-04")
        self.assertEqual(row.hour_of_day, 20)
        self.assertEqual(row.day_of_week, 1)  # Spark dayofweek: Sunday = 1
        self.assertEqual(row.entries, 150.0)

    def test_baseline_aggregation(self):
        from processing.build_baseline import build_baseline_dataframes

        ridership = self.spark.createDataFrame(
            [
                {
                    "station_complex_id": "613",
                    "entries": 100.0,
                    "transit_timestamp": "2024-01-03 08:00:00",
                    "date": "2024-01-03",
                    "hour_of_day": 8,
                    "day_of_week": 4,
                    "weather_bucket": "clear",
                },
                {
                    "station_complex_id": "613",
                    "entries": 200.0,
                    "transit_timestamp": "2024-01-10 08:00:00",
                    "date": "2024-01-10",
                    "hour_of_day": 8,
                    "day_of_week": 4,
                    "weather_bucket": "clear",
                },
            ]
        )
        baseline, station_max = build_baseline_dataframes(ridership, lookback_days=0)
        self.assertEqual(baseline.count(), 1)
        self.assertEqual(station_max.collect()[0].max_hourly_entries, 200.0)

    def test_speed_layer_join_uses_event_timestamp(self):
        from processing.speed_layer_join import build_delay_stream

        vehicles = self.spark.createDataFrame(
            [
                {
                    "trip_id": "trip-1",
                    "stop_id": "A01N",
                    "station_complex_id": "611",
                    "event_timestamp": "2026-05-05 08:00:00",
                },
                {
                    "trip_id": "trip-2",
                    "stop_id": "A02N",
                    "station_complex_id": None,
                    "event_timestamp": "2026-05-05 08:00:00",
                },
            ]
        )
        delays = self.spark.createDataFrame(
            [
                {
                    "trip_id": "trip-1",
                    "stop_id": "A01N",
                    "arrival_delay_secs": 90,
                    "event_timestamp": "2026-05-05 08:01:00",
                },
                {
                    "trip_id": "trip-1",
                    "stop_id": "A01N",
                    "arrival_delay_secs": 30,
                    "event_timestamp": "2026-05-05 08:04:00",
                },
            ]
        )

        result = build_delay_stream(vehicles, delays)
        rows = result.collect()
        self.assertGreater(len(rows), 0)
        self.assertEqual({row.station_complex_id for row in rows}, {"611"})
        self.assertEqual({row.avg_arrival_delay_secs for row in rows}, {60.0})


    # ----- speed layer join window -------------------------------------------------------------

    def test_speed_layer_join_ignores_updates_outside_the_window(self):
        from processing.speed_layer_join import build_delay_stream

        vehicles = self.spark.createDataFrame(
            [{"trip_id": "t1", "stop_id": "A01N", "station_complex_id": "611", "event_timestamp": "2026-05-05 08:00:00"}]
        )
        delays = self.spark.createDataFrame(
            [
                {"trip_id": "t1", "stop_id": "A01N", "arrival_delay_secs": 600, "event_timestamp": "2026-05-05 08:06:00"},
                {"trip_id": "t1", "stop_id": "A01N", "arrival_delay_secs": 120, "event_timestamp": "2026-05-05 08:05:00"},
            ]
        )
        rows = build_delay_stream(vehicles, delays).collect()
        # 08:05 is exactly on the 5 minute edge and counts; 08:06 does not.
        self.assertEqual({row.avg_arrival_delay_secs for row in rows}, {120.0})

    # ----- lambda merge scoring ----------------------------------------------------------------

    def _score_inputs(self):
        from pyspark.sql import functions as F

        # 12:00 UTC on Tuesday 5 May 2026 is 08:00 Tuesday in New York (Spark dayofweek 3).
        # The timestamp is parsed by Spark (session time zone UTC) so the test does not depend on
        # the time zone of the computer running it.
        batch = self.spark.createDataFrame(
            [
                ("611", "2026-05-05 12:00:00", 240.0),
                ("S31", "2026-05-05 12:00:00", 240.0),
            ],
            "station_complex_id string, event_timestamp string, avg_arrival_delay_secs double",
        ).withColumn("event_timestamp", F.col("event_timestamp").cast("timestamp"))
        baseline = self.spark.createDataFrame(
            [
                ("611", 3, 8, "clear", 600.0),
                ("611", 3, 8, "rain", 900.0),
            ],
            "station_complex_id string, day_of_week int, hour_of_day int, weather_bucket string, avg_entries double",
        )
        station_max = self.spark.createDataFrame([("611", 1000.0)], "station_complex_id string, max_hourly_entries double")
        bridge = self.spark.createDataFrame(
            [("611", "Times Sq-42 St"), ("S31", "St George")], "station_complex_id string, complex_name string"
        )
        return batch, baseline, station_max, bridge

    def test_score_batch_uses_the_live_weather_baseline(self):
        from processing.lambda_merge import score_batch

        batch, baseline, station_max, bridge = self._score_inputs()
        rows = {r.station_complex_id: r for r in score_batch(batch, baseline, station_max, bridge, weather_bucket="rain").collect()}
        self.assertEqual(rows["611"].baseline_source, "weather")
        self.assertAlmostEqual(rows["611"].demand_intensity, 0.9)

    def test_score_batch_falls_back_to_clear_when_the_bucket_has_no_row(self):
        from processing.lambda_merge import score_batch

        batch, baseline, station_max, bridge = self._score_inputs()
        rows = {r.station_complex_id: r for r in score_batch(batch, baseline, station_max, bridge, weather_bucket="snow").collect()}
        self.assertEqual(rows["611"].baseline_source, "clear_fallback")
        self.assertAlmostEqual(rows["611"].demand_intensity, 0.6)
        self.assertAlmostEqual(rows["611"].service_deficit, 0.75)
        self.assertAlmostEqual(rows["611"].congestion_score, 0.45)
        self.assertEqual(rows["611"].alert_level, "MODERATE")

    def test_score_batch_marks_stations_without_a_baseline(self):
        from processing.lambda_merge import score_batch

        batch, baseline, station_max, bridge = self._score_inputs()
        rows = {r.station_complex_id: r for r in score_batch(batch, baseline, station_max, bridge, weather_bucket="clear").collect()}
        sir = rows["S31"]
        self.assertEqual(sir.alert_level, "NO_BASELINE")
        self.assertEqual(sir.baseline_source, "none")
        self.assertIsNone(sir.congestion_score)
        self.assertIsNone(sir.demand_intensity)
        # The delay itself is still reported.
        self.assertAlmostEqual(sir.predicted_delay_mins, 4.0)

    # ----- baseline smoothing ------------------------------------------------------------------

    def test_baseline_thin_weather_bucket_uses_all_weather_average(self):
        from processing.build_baseline import build_baseline_dataframes

        def row(date, entries, bucket):
            return {
                "station_complex_id": "613",
                "entries": entries,
                "date": date,
                "hour_of_day": 8,
                "day_of_week": 4,
                "weather_bucket": bucket,
                "transit_timestamp": f"{date} 08:00:00",
            }

        ridership = self.spark.createDataFrame(
            [
                row("2026-01-07", 100.0, "clear"),
                row("2026-01-14", 100.0, "clear"),
                row("2026-01-21", 100.0, "clear"),
                row("2026-01-28", 400.0, "snow"),
            ]
        )
        by_bucket = {r.weather_bucket: r for r in build_baseline_dataframes(ridership, lookback_days=0, min_bucket_obs=3)[0].collect()}
        self.assertAlmostEqual(by_bucket["clear"].avg_entries, 100.0)
        # One snow observation is too thin: it uses the all-weather average (100, 100, 100, 400 -> 175).
        self.assertAlmostEqual(by_bucket["snow"].avg_entries, 175.0)

        raw = {r.weather_bucket: r for r in build_baseline_dataframes(ridership, lookback_days=0, min_bucket_obs=0)[0].collect()}
        self.assertAlmostEqual(raw["snow"].avg_entries, 400.0)

    # ----- trip delay plausibility -------------------------------------------------------------

    def test_bound_computed_delays_drops_implausible_estimates(self):
        from processing.gtfs_trips_consumer import bound_computed_delays

        df = self.spark.createDataFrame(
            [
                ("ok-full", "full", 600),
                ("big-full", "full", 4000),
                ("early-full", "full", -3000),
                ("ok-prefix", "prefix", 700),
                ("big-prefix", "prefix", 1080),
                ("no-match", None, 120),
            ],
            "name string, sched_match string, arrival_delay_computed int",
        )
        kept = {r.name: r.arrival_delay_computed for r in bound_computed_delays(df).collect()}
        self.assertEqual(kept["ok-full"], 600)
        self.assertEqual(kept["ok-prefix"], 700)
        for name in ("big-full", "early-full", "big-prefix", "no-match"):
            self.assertIsNone(kept[name], name)


if __name__ == "__main__":
    unittest.main()
