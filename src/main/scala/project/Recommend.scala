package project
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._ 
import java.util.Locale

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

    // coOccurrences join with itemCounts twice to compute cosine similarity
    val c1 = itemCounts.select(col("aid").as("c1_aid"), col("aidpersession_count").as("col1"))
    val c2 = itemCounts.select(col("aid").as("c2_aid"), col("aidpersession_count").as("col2"))

    val similarities = coOccurrences
            .join(c1, col("aid1") === col("c1_aid"))
            .join(c2, col("aid2") === col("c2_aid"))
            .withColumn("similarity", col("co_count") / sqrt(col("col1") * col("col2")))
            .select("aid1", "aid2", "co_count", "similarity")
            .cache()

    // Find the most popular aid (POP)
    val popRow = itemCounts
        .orderBy(desc("aidpersession_count"), asc("aid"))
        .first()

    val popItem = popRow.getLong(0)
    val popItemCount  = popRow.getLong(1)


    // Collect Top 10 pairs (TOP)
    val topPairs = coOccurrences
    .orderBy(desc("co_count"), asc("aid1"), asc("aid2"))
    .take(10)

    // find all neighbors of pop (either aid 1 or 2)
    val popNeighbors = similarities
    .filter(col("aid1") === popItem || col("aid2") ===popItem)
    .select(
        when(col("aid1") === popItem, col("aid2")).otherwise(col("aid1")).as("neighbor"),
        col("co_count"),
        col("similarity")
    )

    val topByCount = popNeighbors
    .orderBy(desc("co_count"), asc("neighbor"))
    .take(10)

    val topBySimilar = popNeighbors
    .orderBy(desc("similarity"), asc("neighbor"))
    .take(10)

    // Print formatted RESULT lines
    println("======================================")
    println(s"RESULT\tPOP\t$popItem\t$popItemCount")

    topPairs.zipWithIndex.foreach { case (row, idx) =>
    val rank = idx + 1
    println(s"RESULT\tTOP\t$rank\t${row.getLong(0)}\t${row.getLong(1)}\t${row.getLong(2)}")
    }

    topByCount.zipWithIndex.foreach { case (row, idx) =>
    val rank = idx + 1
    println(s"RESULT\tCNT\t$rank\t${row.getLong(0)}\t${row.getLong(1)}")
    }

    topBySimilar.zipWithIndex.foreach { case (row, idx) =>
    val rank = idx + 1
    val simStr = String.format(Locale.US, "%.4f", Double.box(row.getDouble(2)))
    println(s"RESULT\tSIM\t$rank\t${row.getLong(0)}\t${row.getLong(1)}\t$simStr")
    }
    println("======================================")

    spark.stop()


}
}