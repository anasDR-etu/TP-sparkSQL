package com.oracle;

import org.apache.spark.sql.AnalysisException;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import static org.apache.spark.sql.functions.col;


import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

public class SparkSQLApp {
    public static void main(String[] args) {

        SparkSession ss = SparkSession.builder()
                .appName("SparkSQLApp")
                .master("local[*]")
                .getOrCreate();

        Dataset<Row> df = ss.read()
                .option("header", true)
                .option("inferSchema", true)
                .csv("src/main/resources/rentals.csv");

        df.printSchema();
        df.show(5);
        System.out.println("Total rentals: " + df.count());

        df.createOrReplaceTempView("bike_rentals_view");

        ss.sql("SELECT * FROM rentals WHERE duration_minutes > 30").show();

        ss.sql("SELECT * FROM rentals WHERE start_station = 'Station A'").show();

        ss.sql("SELECT SUM(price) AS total_revenue FROM rentals").show();

        ss.sql("SELECT start_station, COUNT(*) AS rental_count " +
                "FROM rentals GROUP BY start_station").show();

        ss.sql("SELECT start_station, AVG(duration_minutes) AS avg_duration " +
                "FROM rentals GROUP BY start_station").show();

        ss.sql("SELECT start_station, COUNT(*) AS rental_count " +
                "FROM rentals GROUP BY start_station " +
                "ORDER BY rental_count DESC LIMIT 1").show();

        ss.sql("SELECT HOUR(start_time) AS rental_hour, COUNT(*) AS rentals " +
                "FROM rentals GROUP BY HOUR(start_time) " +
                "ORDER BY rental_hour").show();

        ss.sql("SELECT start_station, COUNT(*) AS rentals " +
                "FROM rentals " +
                "WHERE HOUR(start_time) BETWEEN 7 AND 12 " +
                "GROUP BY start_station " +
                "ORDER BY rentals DESC LIMIT 1").show();

        ss.sql("SELECT AVG(age) AS average_age FROM rentals").show();

        ss.sql("SELECT gender, COUNT(*) AS users_count " +
                "FROM rentals GROUP BY gender").show();

        ss.sql("""
                SELECT age_group, COUNT(*) AS rentals
                FROM (
                    SELECT CASE
                        WHEN age BETWEEN 18 AND 30 THEN '18-30'
                        WHEN age BETWEEN 31 AND 40 THEN '31-40'
                        WHEN age BETWEEN 41 AND 50 THEN '41-50'
                        ELSE '51+'
                    END AS age_group
                    FROM rentals
                )
                GROUP BY age_group
                ORDER BY rentals DESC
                """).show();

        ss.stop();
    }
}