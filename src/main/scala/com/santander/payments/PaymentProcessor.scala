package com.santander.payments

import org.apache.log4j.Logger
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{IntegerType, TimestampType}


object PaymentProcessor {
  val logger: Logger = Logger.getLogger(getClass.getName)

  def loadCsv(spark: SparkSession, filePath: String): DataFrame = {
    spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .option("ignoreLeadingWhiteSpace", "true")
      .option("ignoreTrailingWhiteSpace", "true")
      .csv(filePath)
  }

  def detectAndDropDuplicates(payments: DataFrame): DataFrame = {
    val window = Window.partitionBy("PAYMENT_ID")
    val duplicateIdPayments = payments
      .withColumn("DUPLICATES", count("PAYMENT_ID").over(window))
      .filter(col("DUPLICATES") > 1)
      .drop("DUPLICATES")
      .withColumn("ETL_TIMESTAMP", current_timestamp)

    val duplicateCount = duplicateIdPayments.count()
    if (duplicateCount > 0) {
      logger.warn(s"Found $duplicateCount rows with duplicate PAYMENT_ID")
      duplicateIdPayments.write
        .mode("append")
        .option("header", "true")
        .parquet("output/duplicate_records.parquet")
    }

    payments.dropDuplicates(payments.columns)
  }

  def convertCurrency(payments: DataFrame, exchangeRates: DataFrame, targetCurrency: String = "EUR"): DataFrame = {

    val window = Window
      .partitionBy("FROM_CURRENCY", "TO_CURRENCY")
      .orderBy(col("PARTITION_DATE").desc)

    val targetCurrencyRates = exchangeRates
      .filter(col("TO_CURRENCY") === targetCurrency)
      .withColumn("ROW_NUMBER", row_number.over(window))
      .filter(col("ROW_NUMBER") === 1)
      .drop("ROW_NUMBER", "PARTITION_DATE")

    val exchangedPayments = payments.join(
      broadcast(targetCurrencyRates),
      payments("CURRENCY") === targetCurrencyRates("FROM_CURRENCY"),
      "left"
    ).withColumn("EXCHANGED_AMOUNT", col("AMOUNT") * col("RATE"))

    val missingRates = exchangedPayments
      .filter(col("RATE").isNull)
      .select("CURRENCY")
      .distinct

    if (!missingRates.isEmpty) {
      logger.warn(s"Dropping rows where no exchange rate to $targetCurrency found," +
        s" from following currencies: ${missingRates.collectAsList}")
    }

    exchangedPayments.filter(col("RATE").isNotNull)
  }

  def createReport(payments: DataFrame): DataFrame = {
    val threeMonthWindow = Window
      .partitionBy("CUSTOMER_ID", "COUNTRY")
      .orderBy("MONTH")
      .rowsBetween(-2, 0)

    val countryWindow = Window
      .partitionBy("MONTH", "COUNTRY")
      .orderBy(col("TOTAL_PAYMENTS_EUR").desc)

    val monthlyPayments = payments
      .withColumn("MONTH", date_format(col("DATE"), "yyyy-MM").cast(TimestampType))
      .groupBy("CUSTOMER_ID", "MONTH", "COUNTRY")
      .agg(
        sum("EXCHANGED_AMOUNT").cast(IntegerType).as("TOTAL_PAYMENTS_EUR"),
        max("EXCHANGED_AMOUNT").cast(IntegerType).as("MAX_PAYMENT_EUR"),
        max("PARTITION_DATE").as("PARTITION_DATE")
      )

    monthlyPayments
      .withColumn("ROLLING_3M_AVG_EUR", round(avg("TOTAL_PAYMENTS_EUR").over(threeMonthWindow), 2))
      .withColumn("COUNTRY_RANK", dense_rank.over(countryWindow))
  }


}
