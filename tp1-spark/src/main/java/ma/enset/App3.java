package ma.enset;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import scala.Tuple2;

import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;

public class App3 {
    public static void main(String[] args) {
        // Configuration Spark
        SparkConf conf = new SparkConf()
                .setAppName("Total des ventes par ville et par année")
                .setMaster("local[*]"); // Pour test en local
        
        JavaSparkContext sc = new JavaSparkContext(conf);

        try {
            // Lecture du fichier ventes.txt
            JavaRDD<String> salesLines = sc.textFile("ventes.txt");

            // Transformation en paires ((ville, année), prix)
            JavaPairRDD<Tuple2<String, Integer>, Double> cityYearPricePairs = salesLines
                    .filter(line -> !line.trim().isEmpty() && line.split("\\s+").length >= 4)
                    .mapToPair(line -> {
                        String[] fields = line.split("\\s+");
                        // Structure: date ville produit prix
                        String dateStr = fields[0];
                        String city = fields[1];
                        double price = Double.parseDouble(fields[3]);
                        
                        // Extraction de l'année de la date
                        int year = extractYear(dateStr);
                        
                        // Clé composite: (ville, année)
                        Tuple2<String, Integer> cityYearKey = new Tuple2<>(city, year);
                        return new Tuple2<>(cityYearKey, price);
                    });

            // Calcul du total des ventes par ville et par année
            JavaPairRDD<Tuple2<String, Integer>, Double> totalSalesByCityYear = cityYearPricePairs
                    .reduceByKey((price1, price2) -> price1 + price2);

            // Tri et affichage des résultats
            System.out.println("=== Total des ventes par ville et par année ===");
            totalSalesByCityYear
                    .sortByKey((tuple1, tuple2) -> {
                        // Tri d'abord par ville, puis par année
                        int cityComparison = tuple1._1.compareTo(tuple2._1);
                        if (cityComparison != 0) {
                            return cityComparison;
                        }
                        return tuple1._2.compareTo(tuple2._2);
                    })
                    .foreach(result -> 
                        System.out.printf("Ville: %-15s | Année: %d | Total: %.2f€%n", 
                                result._1._1, result._1._2, result._2)
                    );

            // Statistiques supplémentaires
            System.out.println("\n=== Statistiques ===");
            long totalRecords = totalSalesByCityYear.count();
            double grandTotal = totalSalesByCityYear.values().reduce((sum1, sum2) -> sum1 + sum2);
            
            System.out.printf("Nombre total d'enregistrements: %d%n", totalRecords);
            System.out.printf("Chiffre d'affaires total: %.2f€%n", grandTotal);

            // Sauvegarde des résultats
            totalSalesByCityYear.coalesce(1).saveAsTextFile("output/sales_by_city_year");
            System.out.println("\nRésultats sauvegardés dans: output/sales_by_city_year");

        } catch (Exception e) {
            System.err.println("Erreur lors du traitement: " + e.getMessage());
            e.printStackTrace();
        } finally {
            // Fermeture du contexte Spark
            sc.close();
        }
    }

    /**
     * Méthode pour extraire l'année d'une date
     * Supporte différents formats de date couramment utilisés
     */
    private static int extractYear(String dateStr) {
        try {
            // Format ISO (yyyy-MM-dd)
            if (dateStr.matches("\\d{4}-\\d{2}-\\d{2}")) {
                return LocalDate.parse(dateStr, DateTimeFormatter.ofPattern("yyyy-MM-dd")).getYear();
            }
            // Format européen (dd/MM/yyyy)
            else if (dateStr.matches("\\d{2}/\\d{2}/\\d{4}")) {
                return LocalDate.parse(dateStr, DateTimeFormatter.ofPattern("dd/MM/yyyy")).getYear();
            }
            // Format avec tirets européen (dd-MM-yyyy)
            else if (dateStr.matches("\\d{2}-\\d{2}-\\d{4}")) {
                return LocalDate.parse(dateStr, DateTimeFormatter.ofPattern("dd-MM-yyyy")).getYear();
            }
            // Si le format n'est pas reconnu, essayer d'extraire l'année directement
            else if (dateStr.matches(".*\\d{4}.*")) {
                String yearStr = dateStr.replaceAll(".*?(\\d{4}).*", "$1");
                return Integer.parseInt(yearStr);
            }
            else {
                throw new IllegalArgumentException("Format de date non supporté: " + dateStr);
            }
        } catch (DateTimeParseException | NumberFormatException e) {
            System.err.println("Erreur lors du parsing de la date: " + dateStr);
            // Valeur par défaut si la date ne peut pas être parsée
            return 1900;
        }
    }
}