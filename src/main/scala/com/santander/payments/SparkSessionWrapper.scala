package com.santander.payments

import org.apache.spark.sql.SparkSession

trait SparkSessionWrapper {
  lazy val spark = SparkSession.builder()
    .appName("Customer Income Reporting")
    .master("local[*]")
    .getOrCreate()
}
