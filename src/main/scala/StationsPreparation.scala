import org.apache.spark.rdd.RDD

object StationsPreparation {

  /**
   * Resolves the problem of having more cities per geoCell: each cell gets one city,
   * the alphabetical minimum.
   *
   * Returns: stationId -> (geoCell, city)
   */
  def stationInfo(rddStations: RDD[(String, String, String, (Int, Int))]): Map[String, ((Int, Int), String)] = {
    val stations = rddStations.collect() // the only Spark job of the preparation

    val cellCity: Map[(Int, Int), String] =
      stations.groupBy(_._4).map({case (cell, stations) => cell -> stations.map(_._2).min })

    stations.map(s => s._1 -> (s._4, cellCity(s._4))).toMap
  }
}
