package ma.enset;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import scala.Tuple2;

public class App1 {
    public static void main(String[] args) {
        SparkConf conf = new SparkConf()
                .setAppName("Total des ventes par ville")
                .setMaster("local[*]"); 
        
        JavaSparkContext sc = new JavaSparkContext(conf);

        try {
            JavaRDD<String> salesLines = sc.textFile("ventes.txt");

            JavaPairRDD<String, Double> cityPricePairs = salesLines
                    .filter(line -> !line.trim().isEmpty() && line.split("\\s+").length >= 4)
                    .mapToPair(line -> {
                        String[] fields = line.split("\\s+");
                        String city = fields[1];
                        double price = Double.parseDouble(fields[3]);
                        return new Tuple2<>(city, price);
                    });

            JavaPairRDD<String, Double> totalSalesByCity = cityPricePairs
                    .reduceByKey((price1, price2) -> price1 + price2);

            // Affichage des résultats
            System.out.println("=== Total des ventes par ville ===");
            totalSalesByCity
                    .sortByKey() // Tri par ville
                    .foreach(result -> 
                        System.out.printf("Ville: %-15s | Total: %.2f€%n", 
                                result._1, result._2)
                    );

            totalSalesByCity.coalesce(1).saveAsTextFile("output/sales_by_city");
            System.out.println("\nRésultats sauvegardés dans: output/sales_by_city");

        } catch (Exception e) {
            System.err.println("Erreur lors du traitement: " + e.getMessage());
            e.printStackTrace();
        } finally {
            sc.close();
        }
    }
}