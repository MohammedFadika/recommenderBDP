package project
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._ 


object Recommend {
    def main(args: Array[String]): Unit = {
    require( args.length == 1, "Usage: Recommend <input-jsonl-path>" )
    val inputPath = args(0)

    val spark = SparkSession.builder().appName("Recommend").getOrCreate()    // sparksession
    spark.sparkContext.setLogLevel("WARN")     // muting unecessary loginfos 
    val rawData = spark.read.json(inputPath)

    // flatening the nested array 
    val eventsData = rawData.select(
                      col("session"),
                      explode(col("events")).as("event")
                    ).select(
                      col("session"),
                      col("event.aid").as("aid"),
                      col("event.ts").as("ts"),
                      col("event.type").as("type")
                    )

    // Unique (session, aid) pairs
    val sessionItems = eventsData
    .select("session", "aid")
    .distinct()
    .cache()

    // how many unique sessions each aid appears in
    val itemCounts = sessionItems
    .groupBy("aid")
    .count()
    .withColumnRenamed("count", "aidpersession_count")
    
    itemCounts
        .orderBy(desc("aidpersession_count"), asc("aid"))
        .show(5)

    // Self-join to find pairs of aids by same session 
    val table1 = sessionItems.as("table1")
    val table2 = sessionItems.as("table2")

    val coOccurrences = table1.join(
        table2,
        col("table1.session") === col("table2.session") && col("table1.aid") < col("table2.aid")
    )
    .select(
        col("table1.aid").as("aid1"),
        col("table2.aid").as("aid2")
    )
    .groupBy("aid1", "aid2")
    .count()
    .withColumnRenamed("count", "co_count")

    // Top 10 most frequent aid pairs (tie-breaking by ascending aid's)
    coOccurrences
    .orderBy(desc("co_count"), asc("aid1"), asc("aid2"))
    .show(10)

    spark.stop()
}
}