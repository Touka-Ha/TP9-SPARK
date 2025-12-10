package tp9;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import static org.apache.spark.sql.functions.*;

public class StreamingWordCount {
  public static void main(String[] args) throws Exception {
    String host = (args.length > 0) ? args[0] : "nc-server";
    String port = (args.length > 1) ? args[1] : "9999";

    SparkSession spark = SparkSession.builder()
      .appName("TP9-StructuredStreaming-WordCount")
      .getOrCreate();

    spark.sparkContext().setLogLevel("WARN");

    Dataset<Row> lines = spark.readStream()
      .format("socket")
      .option("host", host)
      .option("port", port)
      .load();

    Dataset<Row> words = lines
      .select(explode(split(col("value"), "\\s+")).alias("word"))
      .filter(length(col("word")).gt(0));

    Dataset<Row> counts = words.groupBy("word").count().orderBy(col("count").desc());

    counts.writeStream()
      .outputMode("complete")
      .format("console")
      .option("truncate", "false")
      .option("numRows", 100)
      .start()
      .awaitTermination();
  }
}