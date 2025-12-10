package tp9;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.*;
import scala.Tuple2;

import java.io.*;
import java.nio.file.*;

public class WordCountApp {

  private static String extractResourceToTempPath(String resourceName) throws Exception {
    InputStream in = WordCountApp.class.getResourceAsStream(resourceName);
    if (in == null) throw new FileNotFoundException("Resource not found: " + resourceName);

    Path tmp = Files.createTempFile("tp9-input-", ".txt");
    Files.copy(in, tmp, StandardCopyOption.REPLACE_EXISTING);
    in.close();
    return tmp.toUri().toString(); // file://...
  }

  public static void main(String[] args) throws Exception {
    String input;
    String output;

    if (args.length >= 2) {
      input = args[0];
      output = args[1];
    } else {
      input = extractResourceToTempPath("/input.txt");
      output = "file:///tmp/tp9_wc_out_" + System.currentTimeMillis();
      System.out.println("No args -> using resource input and local output: " + output);
    }

    SparkConf conf = new SparkConf().setAppName("TP9-WordCount");
    if (args.length < 2) conf.setMaster("local[*]");

    JavaSparkContext sc = new JavaSparkContext(conf);

    JavaRDD<String> lines = sc.textFile(input);
    JavaPairRDD<String, Integer> counts =
        lines.flatMap(s -> java.util.Arrays.asList(s.split("\\\\s+")).iterator())
             .mapToPair(w -> new Tuple2<>(w, 1))
             .reduceByKey(Integer::sum);

    counts.saveAsTextFile(output);
    sc.close();
  }
}
