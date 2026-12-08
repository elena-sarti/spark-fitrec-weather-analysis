import java.time.{LocalDateTime, ZoneOffset}
import scala.util.Try

/**
 * Parser for the datasets:
 *  - fitrec.csv
 *    0: user_id, 1: workout_id, 2: sport, 3: gender, 4: timestamp,
 *    5: speed_kmh, 6: heart_rate, 7: altitude, 8: latitude, 9: longitude
 *  - meteo_hourly.csv
 *    0: station_id, 1: date (YYYY-MM-DD), 2: hour, 3: temp
 *  - stations.csv
 *    0: station_id, 1: city, 2: country, 3: latitude, 4: longitude,
 *    5: elevation, 6: date_begin, 7: date_end
 */
object FitRecWeatherParser {

  /** Converts a Unix timestamp in the corresponding hourly bucket. */
  def hourBucketFromTimestamp(timestampStr: String): Long = {
    val ts = timestampStr.trim.toDouble.toLong
    Math.floorDiv(ts, 3600L)
  }

  /** Converts (YYYY-MM-DD, hour) in the corresponding hourly bucket. */
  def hourBucketFromDateHour(dateStr: String, hourStr: String): Long = {
    val Array(y, m, d) = dateStr.trim.split("-").map(_.toInt)
    val h = hourStr.trim.split(":")(0).toInt
    val epochSec = LocalDateTime.of(y, m, d, h, 0).toEpochSecond(ZoneOffset.UTC)
    Math.floorDiv(epochSec, 3600L)
  }

  private def cell(lat: Double, lon: Double): (Int, Int) = {
    (Math.rint(lat).toInt, Math.rint(lon).toInt)
  }

  /**
   * Parses a line of the workouts dataset.
   * Returns: (user_id, workout_id, sport, gender, hour_bucket, speed_kmh, (lat_cell, lon_cell))
   */
  def parseFitRecLine(line: String): Option[(Int, Int, String, String, Long, Double, (Int, Int))] = {
    Try {
      val parts = line.split(",", -1)
      if (parts.length < 10) None
      else {
        val userId = parts(0).trim.toInt
        val workoutId = parts(1).trim.toInt
        val sport = parts(2).trim.toLowerCase
        val gender = parts(3).trim.toLowerCase
        val hourBucket = hourBucketFromTimestamp(parts(4))
        val speedKmh = parts(5).trim.toDouble
        val lat = parts(8).trim.toDouble
        val lon = parts(9).trim.toDouble

        if (speedKmh <= 0.0 || (gender != "male" && gender != "female")) None
        else Some((userId, workoutId, sport, gender, hourBucket, speedKmh, cell(lat, lon)))
      }
    }.toOption.flatten
  }

  /**
   * Parses a line of the weather dataset.
   * Returns: (station_id, hour_bucket, temp_celsius)
   */
  def parseWeatherLine(line: String): Option[(String, Long, Double)] = {
    Try {
      val parts = line.split(",", -1)
      if (parts.length < 4) None
      else {
        val stationId = parts(0).trim
        val hourBucket = hourBucketFromDateHour(parts(1), parts(2))
        val temp = parts(3).trim.toDouble
        Some((stationId, hourBucket, temp))
      }
    }.toOption.flatten
  }

  /**
   * Parses a line of the stations dataset.
   * Returns: (station_id, city, country, (lat_cell, lon_cell))
   */
  def parseStationsLine(line: String): Option[(String, String, String, (Int, Int))] = {
    Try {
      val parts = line.split(",", -1)
      if (parts.length < 5) None
      else {
        val stationId = parts(0).trim
        val city = parts(1).trim
        val country = parts(2).trim
        val lat = parts(3).trim.toDouble
        val lon = parts(4).trim.toDouble
        Some((stationId, city, country, cell(lat, lon)))
      }
    }.toOption.flatten
  }
}