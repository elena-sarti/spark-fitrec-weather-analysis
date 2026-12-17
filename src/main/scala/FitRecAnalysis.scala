import org.apache.spark.sql.SparkSession
import utils._
import org.apache.spark.sql.SaveMode
import org.apache.spark.{HashPartitioner, SparkConf}
import org.apache.spark.storage.StorageLevel

object FitRecAnalysis {

    val path_to_big = "/datasets/big/"

    val path_fitrec = path_to_big + "fitrec.csv"
    val path_weather = path_to_big + "meteo_hourly.csv"
    val path_stations = path_to_big + "stations.csv"

    val output_columns = Seq("temperatureRange", "city", "sport", "gender", "avgSpeedVariationPct")
    val path_output_naive = "/output/temperatureImpact"
    val path_output_opt = "/output/temperatureImpact_optimized"

    /** 5°C wide bucket, identified by its lower bound. */
    def temperatureRange(temperature: Double): Int =
        Math.floor(temperature / 5.0).toInt * 5

    /** Same as Python's round(x, 4): exact decimal value. */
    def round4(x: Double): Double =
        BigDecimal(x).setScale(4, BigDecimal.RoundingMode.HALF_EVEN).toDouble

    def main(args: Array[String]): Unit = {
        // Create a SparkConf object; the configuration settings put here will override those given in the spark-submit
        val sparkConf = new SparkConf()
            .setAppName("FitRec weather analysis job")
        //  .set("spark.executor.memory", "4g")
        //  .set("spark.executor.cores", "4")
        //  .set("spark.executor.instances", "2")
        val spark = SparkSession.builder.config(sparkConf).getOrCreate()

        val sqlContext = spark.sqlContext // needed to save as CSV
        import sqlContext.implicits._

        if (args.length < 2) {
            println("The first parameter should indicate the deployment mode (\"local\", \"remote\", or \"sharedRemote\")")
            println("The second parameter should indicate the job: "
                + "1 for the non-optimized version,"
                + "2 for the optimized version,")
            return
        }

        val deploymentMode = args(0)
        Commons.initializeSparkContext(deploymentMode, spark.sparkContext)
        var writeMode = deploymentMode
        if (deploymentMode == "sharedRemote") {
            writeMode = "remote"
        }

        val job = args(1)

        val rddFitRec = spark.sparkContext.
            textFile(Commons.getDatasetPath(deploymentMode, path_fitrec)).
            flatMap(FitRecWeatherParser.parseFitRecLine).
            filter(FitRecCleaning.isValid _)
        val rddWeather = spark.sparkContext.
            textFile(Commons.getDatasetPath(deploymentMode, path_weather)).
            flatMap(FitRecWeatherParser.parseWeatherLine)
        val rddStations = spark.sparkContext.
            textFile(Commons.getDatasetPath(deploymentMode, path_stations)).
            flatMap(FitRecWeatherParser.parseStationsLine)

        // Preparation on the stations dataset, done on the driver: only few KBs
        val stationInfo = StationsPreparation.stationInfo(rddStations)

        // Version 1: non-optimized job
        if (job == "1") {
            val rddStationInfo = spark.sparkContext.parallelize(stationInfo.toSeq)
            // (stationId, (geoCell, city))

            val rddWeatherKV = rddWeather.map(x => (x._1, (x._2, x._3)))
            // map -> (stationId, (hourBucket, temperature))

            // join between weather and stations
            val rddJoinedWeather = rddStationInfo.
                join(rddWeatherKV).
                map({
                    case (_, ((geoCell, city), (hourBucket, temperature))) =>
                        ((geoCell, hourBucket), (temperature, 1, city))
                }).
                reduceByKey((t1, t2) => (t1._1 + t2._1, t1._2 + t2._2, t1._3)).
                mapValues(x => (x._1 / x._2, x._3))
            // join ->         (stationId, ((geoCell, city), (hourBucket, temperature)))
            // map ->          ((geoCell, hourBucket), (temperature, 1, city))
            // reduceByKey ->  ((geoCell, hourBucket), (totalTemperature, count, city))  city is the same for the whole cell
            // mapValues ->    ((geoCell, hourBucket), (avgTemperature, city))

            // join between FitRec and pre-joined weather
            val rddJoined = rddFitRec.
                map(x => ((x._7, x._5), (x._1, x._3, x._4, x._6))).
                join(rddJoinedWeather).
                map({
                    case (_, ((userId, sport, gender, speed), (avgTemp, city))) =>
                        ((userId, sport), (gender, city, avgTemp, speed))
                })
            // map ->  ((geoCell, hourBucket), (userId, sport, gender, speed))
            // join -> ((geoCell, hourBucket), ((userId, sport, gender, speed), (avgTemp, city)))
            // map ->  ((userId, sport), (gender, city, avgTemp, speed))

            // rdd containing the average speed for (userId, sport)
            val rddAvgUserSpeed = rddFitRec.
                map(x => ((x._1, x._3), (x._6, 1))).
                reduceByKey((v1, v2) => (v1._1 + v2._1, v1._2 + v2._2)).
                mapValues(v => v._1 / v._2)
            // map ->         ((userId, sport), (speed, 1))
            // reduceByKey -> ((userId, sport), (totalSpeed, count))
            // mapValues ->   ((userId, sport), avgSpeed)

            // join with rddAvgUserSpeed, compute the variation from the average speed for each observation and the percentage average speed variation per (tempRange, city, sport, gender)
            rddJoined.
                join(rddAvgUserSpeed).
                map({
                    case ((_, sport), ((gender, city, avgTemp, speed), avgSpeed)) =>
                        ((temperatureRange(avgTemp), city, sport, gender), ((speed - avgSpeed) / avgSpeed, 1))
                }).
                reduceByKey((v1, v2) => (v1._1 + v2._1, v1._2 + v2._2)).
                mapValues(v => round4(v._1 / v._2 * 100) + 0.0).
                sortByKey().
                map({ case ((tempRange, city, sport, gender), avgVar) => (tempRange, city, sport, gender, avgVar) }).
                coalesce(1).
                toDF(output_columns: _*).
                write.format("csv").mode(SaveMode.Overwrite).option("header", "true").
                save(Commons.getDatasetPath(writeMode, path_output_naive))
            // join ->          ((userId, sport), ((gender, city, avgTemp, speed), avgSpeed))
            // map ->           ((tempRange, city, sport, gender), (variation, 1))
            // reduceByKey ->   ((tempRange, city, sport, gender), (sumVariation, count))
            // mapValues ->     ((tempRange, city, sport, gender), avgVariationPct) we add +0.0  in order to have 0.0 instead of -0.0

        // Version 2: optimized job
        } else if (job == "2") {

            /* We can define two HashPartitioners:
            - pCellHour enforces a partitioning criteria on the key (geoCell, hourBucket) -> used on the weather data and in the join between FitRec and weather: since the
            weather RDD is already partitioned with pCellHour, it is not shuffled again in the join.
            - pUserIdSport enforces a partitioning criteria on the key (userId, sport) -> used both on the average speed per (userId, sport)
            and on the joined data, so that the final join does not need any additional shuffle. */
            val pCellHour = new HashPartitioner(42)
            val pUserIdSport = new HashPartitioner(42)
            // The number of partitions is a multiple of the number of cores: 7 executors * 3 cores each -> 21 cores => 2 tasks per core

            val bcStationInfo = spark.sparkContext.broadcast(stationInfo)
            // (stationId, (geoCell, city))

            // Join between weather and stations done with the broadcast: no shuffle for the join
            val rddJoinedWeatherOpt = rddWeather.
                filter(x => bcStationInfo.value.contains(x._1)).
                map { x =>
                    val (geoCell, city) = bcStationInfo.value(x._1)
                    ((geoCell, x._2), (x._3, 1, city))
                }.
                reduceByKey(pCellHour, (t1, t2) => (t1._1 + t2._1, t1._2 + t2._2, t1._3)).
                mapValues(x => (x._1 / x._2, x._3))
            // filter ->        (stationId, hourBucket, temperature) of known stations only
            // map ->           ((geoCell, hourBucket), (temperature, 1, city))
            // reduceByKey ->   ((geoCell, hourBucket), (totalTemperature, count, city))  city is the same for the whole cell
            // mapValues ->     ((geoCell, hourBucket), (avgTemperature, city)) it preserves the partitioning criteria

            // Pre-aggregation of FitRec, since it contains more observations per (geoCell, hour): one row per (user, sport, gender, cell, hour)
            val rddFitPre = rddFitRec.
                map(x => ((x._1, x._3, x._4, x._7, x._5), (x._6, 1))).
                reduceByKey((v1, v2) => (v1._1 + v2._1, v1._2 + v2._2), 42).
                persist(StorageLevel.MEMORY_AND_DISK)
            // map ->           ((userId, sport, gender, geoCell, hourBucket), (speed, 1))
            // reduceByKey ->   ((userId, sport, gender, geoCell, hourBucket), (sumSpeed, count)) we enforce 42 partitions on the resulting RDD => fewer partitions => fewer tasks, and each task runs for a reasonable time (not too low)

            // Join pre-aggregated FitRec with weather
            val rddJoinedPre = rddFitPre.
                map({
                    case ((userId, sport, gender, geoCell, hourBucket), (sumSpeed, count)) =>
                        ((geoCell, hourBucket), (userId, sport, gender, sumSpeed, count))
                }).
                join(rddJoinedWeatherOpt, pCellHour).
                map({
                    case (_, ((userId, sport, gender, sumSpeed, count), (avgTemp, city))) =>
                        ((userId, sport), (gender, city, avgTemp, sumSpeed, count))
                }).
                partitionBy(pUserIdSport)
            // map ->  ((geoCell, hourBucket), (userId, sport, gender, sumSpeed, count))
            // join -> ((geoCell, hourBucket), ((userId, sport, gender, sumSpeed, count), (avgTemp, city)))
            // map ->  ((userId, sport), (gender, city, avgTemp, sumSpeed, count))

            // compute the average speed per (userId, sport)
            val rddAvgUserSpeedPre = rddFitPre.
                map({ case ((userId, sport, _, _, _), v) => ((userId, sport), v) }).
                reduceByKey(pUserIdSport, (v1, v2) => (v1._1 + v2._1, v1._2 + v2._2)).
                mapValues(v => v._1 / v._2)
            // map ->           ((userId, sport), (sumSpeed, count))
            // reduceByKey ->   ((userId, sport), (totalSpeed, totalCount))
            // mapValues ->     ((userId, sport), avgSpeed)

            // join with rddAvgUserSpeedPre, compute the variation from the average speed for each observation and the percentage average speed variation per (tempRange, city, sport, gender)
            rddJoinedPre.
                join(rddAvgUserSpeedPre).
                map({
                    case ((_, sport), ((gender, city, avgTemp, sumSpeed, count), avgSpeed)) =>
                        ((temperatureRange(avgTemp), city, sport, gender), ((sumSpeed - count * avgSpeed) / avgSpeed, count))
                }).
                reduceByKey((v1, v2) => (v1._1 + v2._1, v1._2 + v2._2), 7).
                mapValues(v => round4(v._1 / v._2 * 100) + 0.0).
                sortByKey().
                map({
                    case ((tempRange, city, sport, gender), avgVar) => (tempRange, city, sport, gender, avgVar)
                }).
                coalesce(1).
                toDF(output_columns: _*).
                write.format("csv").mode(SaveMode.Overwrite).option("header", "true").
                save(Commons.getDatasetPath(writeMode, path_output_opt))
            // join ->          ((userId, sport), ((gender, city, avgTemp, sumSpeed, count), avgSpeed))
            // map ->           ((tempRange, city, sport, gender), (sumVariation, count))
            // reduceByKey ->   ((tempRange, city, sport, gender), (totSumVariation, totCount)) we enforce 7 partitions, so each task works for a reasonable amount of time
            // mapValues ->     ((tempRange, city, sport, gender), avgVariationPct)
            // sortByKey ->     same structure, sorted by key
            // map ->           (tempRange, city, sport, gender, avgVariationPct)

            rddFitPre.unpersist()

        } else {
            println("Wrong job number")
        }
    }
}