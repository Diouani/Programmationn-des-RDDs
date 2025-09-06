package ma.enset;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import scala.Tuple2;

import java.util.Arrays;

public class App2 {
    public static void main(String[] args) {
        SparkConf conf = new SparkConf()
                .setAppName("Word Count")
                .setMaster("local[*]");
        JavaSparkContext sc = new JavaSparkContext(conf);

        try {
            JavaRDD<String> rddLines = sc.textFile("words.txt");
            
            // Transformation en mots et comptage
            JavaRDD<String> rddWords = rddLines
                    .flatMap(line -> Arrays.asList(line.toLowerCase().split("\\s+")).iterator())
                    .filter(word -> !word.trim().isEmpty());
                    
            JavaPairRDD<String, Integer> wordsPairRdd = rddWords
                    .mapToPair(word -> new Tuple2<>(word, 1));
                    
            JavaPairRDD<String, Integer> wordWordCount = wordsPairRdd
                    .reduceByKey((elem, accuml) -> elem + accuml);
            
            System.out.println("=== Comptage des mots ===");
            wordWordCount
                    .sortByKey()
                    .foreach(elem -> System.out.printf("%-20s => %d%n", elem._1, elem._2));
                    
            // Sauvegarde des résultats
            wordWordCount.coalesce(1).saveAsTextFile("output/word_count");
            System.out.println("\nRésultats sauvegardés dans: output/word_count");
                    
        } catch (Exception e) {
            System.err.println("Erreur: " + e.getMessage());
            e.printStackTrace();
        } finally {
            sc.close();
        }
    }
}