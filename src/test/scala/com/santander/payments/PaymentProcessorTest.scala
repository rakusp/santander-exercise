package com.santander.payments

import com.holdenkarau.spark.testing.DataFrameSuiteBase
import org.scalatest.funsuite.AnyFunSuite
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions._

class PaymentProcessorTest extends AnyFunSuite with DataFrameSuiteBase {

  test("loadCsv should correctly read files into dataframes") {
    val inputFilePath = getClass.getResource("/payments.csv").getPath
    val result = PaymentProcessor.loadCsv(spark, inputFilePath)
    assert(result.count() === 7)

    val expectedColumns = Seq(
      "PAYMENT_ID",
      "CUSTOMER_ID",
      "COUNTRY",
      "AMOUNT",
      "CURRENCY",
      "DATE",
      "PARTITION_DATE"
    )
    assert(result.columns.toSeq === expectedColumns)

  }

  test("detectAndDropDuplicates should drop only fully duplicate rows") {
    import spark.implicits._
    val payments = Seq(
      (1, "C1", 1000),
      (2, "C1", 2000),
      (2, "C1", 2000),
      (2, "C1", 3000),
      (3, "C2", 1500)
    ).toDF("PAYMENT_ID", "CUSTOMER_ID", "AMOUNT")
    val result = PaymentProcessor.detectAndDropDuplicates(payments)

    assert(result.count() == 4)
    assert(result.filter(col("PAYMENT_ID") === 2).count() === 2)
  }

  test("convertCurrency should apply latest exchange rate and drop missing rates") {
    import spark.implicits._
    val payments = Seq(
      ("C1", "PLN", 1000),
      ("C2", "USD", 500),
      ("C3", "CHF", 300),
      ("C1", "GEL", 700)
    ).toDF("CUSTOMER_ID", "CURRENCY", "AMOUNT")

    val exchangeRates = Seq(
      ("PLN", "EUR", 0.4, "2025-08-16"),
      ("PLN", "EUR", 0.2, "2025-08-17"),
      ("USD", "EUR", 0.9, "2025-08-16")
    ).toDF("FROM_CURRENCY", "TO_CURRENCY", "RATE", "PARTITION_DATE")

    val result = PaymentProcessor.convertCurrency(payments, exchangeRates)

    assert(result.count() == 2)
    val plnRow = result.filter(col("CURRENCY") === "PLN").first()
    assert(plnRow.getAs[Double]("EXCHANGED_AMOUNT") == 1000 * 0.2)
  }

  test("createReport should calculate rolling average correctly") {
    import spark.implicits._
    val paymentsDF = Seq(
      ("C1", "PL", 1000, "2025-06-10", "2025-08-17"),
      ("C1", "PL", 2000, "2025-07-05", "2025-08-17"),
      ("C1", "PL", 500, "2025-08-01", "2025-08-17"),
      ("C2", "PL", 3000, "2025-08-01", "2025-08-17")
    ).toDF("CUSTOMER_ID", "COUNTRY", "EXCHANGED_AMOUNT", "DATE", "PARTITION_DATE")

    val result = PaymentProcessor.createReport(paymentsDF)
    val rollingAverage = result
      .filter(
        col("CUSTOMER_ID") === "C1"
          && col("MONTH") === lit("2025-08").cast(TimestampType)
      )
      .first()
      .getAs[Double]("ROLLING_3M_AVG_EUR")
    assert(Math.abs(rollingAverage - 1166.67) < 0.01)
  }

}
