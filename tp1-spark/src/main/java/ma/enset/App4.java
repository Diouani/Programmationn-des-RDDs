package ma.enset;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import scala.Tuple2;

import java.util.Map;

public class App4 {
    public static void main(String[] args) {
        // Configuration Spark
        SparkConf conf = new SparkConf()
                .setAppName("Analyse avancée des ventes")
                .setMaster("local[*]");
        
        JavaSparkContext sc = new JavaSparkContext(conf);

        try {
            // Lecture du fichier ventes.txt
            JavaRDD<String> salesLines = sc.textFile("ventes.txt");

            // Parse des données
            JavaRDD<SaleRecord> salesData = salesLines
                    .filter(line -> !line.trim().isEmpty() && line.split("\\s+").length >= 4)
                    .map(line -> {
                        String[] fields = line.split("\\s+");
                        return new SaleRecord(fields[0], fields[1], fields[2], Double.parseDouble(fields[3]));
                    });

            System.out.println("=== Analyse avancée des ventes ===\n");

            // 1. Top 5 des villes par chiffre d'affaires
            System.out.println("📊 Top 5 des villes par chiffre d'affaires:");
            JavaPairRDD<String, Double> salesByCity = salesData
                    .mapToPair(record -> new Tuple2<>(record.city, record.price))
                    .reduceByKey((a, b) -> a + b);
            
            salesByCity
                    .mapToPair(tuple -> new Tuple2<>(tuple._2, tuple._1))
                    .sortByKey(false)
                    .take(5)
                    .forEach(result -> 
                        System.out.printf("   %s: %.2f€%n", result._2, result._1));

            // 2. Produit le plus vendu (par quantité)
            System.out.println("\n🏆 Produits les plus vendus:");
            JavaPairRDD<String, Integer> productCount = salesData
                    .mapToPair(record -> new Tuple2<>(record.product, 1))
                    .reduceByKey((a, b) -> a + b);
            
            productCount
                    .mapToPair(tuple -> new Tuple2<>(tuple._2, tuple._1))
                    .sortByKey(false)
                    .take(3)
                    .forEach(result -> 
                        System.out.printf("   %s: %d ventes%n", result._2, result._1));

            // 3. Statistiques générales
            System.out.println("\n📈 Statistiques générales:");
            long totalSales = salesData.count();
            double totalRevenue = salesData.mapToDouble(record -> record.price).sum();
            double avgSale = totalRevenue / totalSales;
            
            System.out.printf("   Nombre total de ventes: %d%n", totalSales);
            System.out.printf("   Chiffre d'affaires total: %.2f€%n", totalRevenue);
            System.out.printf("   Vente moyenne: %.2f€%n", avgSale);

            // 4. Répartition par années
            System.out.println("\n📅 Répartition par années:");
            JavaPairRDD<Integer, Double> salesByYear = salesData
                    .mapToPair(record -> {
                        int year = Integer.parseInt(record.date.substring(0, 4));
                        return new Tuple2<>(year, record.price);
                    })
                    .reduceByKey((a, b) -> a + b);
            
            salesByYear
                    .sortByKey()
                    .foreach(result -> 
                        System.out.printf("   %d: %.2f€%n", result._1, result._2));

            // Sauvegarde des analyses
            salesByCity.coalesce(1).saveAsTextFile("output/analysis_by_city");
            productCount.coalesce(1).saveAsTextFile("output/analysis_by_product");
            salesByYear.coalesce(1).saveAsTextFile("output/analysis_by_year");
            
            System.out.println("\n💾 Analyses sauvegardées dans le dossier output/");

        } catch (Exception e) {
            System.err.println("Erreur lors de l'analyse: " + e.getMessage());
            e.printStackTrace();
        } finally {
            sc.close();
        }
    }

    // Classe interne pour représenter un enregistrement de vente
    static class SaleRecord {
        String date;
        String city;
        String product;
        double price;

        public SaleRecord(String date, String city, String product, double price) {
            this.date = date;
            this.city = city;
            this.product = product;
            this.price = price;
        }
    }
}