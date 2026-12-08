object FitRecCleaning {

  // 99th percentile of the speed per sport, computed on the sample.
  // Fixed constants: they only cut GPS noise, they are not a result of the analysis.
  val MaxSpeedBySport: Map[String, Double] = Map(
    "run"           -> 25.80,
    "bike"          -> 43.45,
    "mountain bike" -> 33.29
  )

  // FitRec record = (userId, workoutId, sport, gender, hourBucket, speed, (latCell, lonCell))
  def isValid(r: (Int, Int, String, String, Long, Double, (Int, Int))): Boolean = {
    MaxSpeedBySport.get(r._3).exists(max => r._6 <= max)
  }

}
