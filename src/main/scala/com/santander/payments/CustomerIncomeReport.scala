package com.santander.payments

import org.apache.log4j.Logger
import org.apache.spark.sql.DataFrame


object CustomerIncomeReport extends SparkSessionWrapper {
  val logger: Logger = Logger.getLogger(getClass.getName)

  def run(payments: DataFrame, exchangeRates: DataFrame): DataFrame = {
    val uniquePayments = PaymentProcessor.detectAndDropDuplicates(payments)
    val exchangedPayments = PaymentProcessor.convertCurrency(uniquePayments, exchangeRates)
    PaymentProcessor.createReport(exchangedPayments)
      .select(
        "CUSTOMER_ID",
        "COUNTRY",
        "MONTH",
        "TOTAL_PAYMENTS_EUR",
        "ROLLING_3M_AVG_EUR",
        "MAX_PAYMENT_EUR",
        "COUNTRY_RANK",
        "PARTITION_DATE"
      )
  }

  def main(args: Array[String]): Unit = {
    val paymentsFilePath = getClass.getResource("/payments.csv").getPath
    val exchangeRateFilePath = getClass.getResource("/exchange_rates.csv").getPath
    val payments = PaymentProcessor.loadCsv(spark, paymentsFilePath)
    val exchangeRates = PaymentProcessor.loadCsv(spark, exchangeRateFilePath)

    val customerIncomeReport = run(payments, exchangeRates)
    customerIncomeReport.write
      .mode("overwrite")
      .option("header", "true")
      .parquet("output/customerIncomeReport.parquet")

    customerIncomeReport.show()

  }
}
