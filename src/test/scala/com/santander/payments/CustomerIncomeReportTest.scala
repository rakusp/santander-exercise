package com.santander.payments

import com.holdenkarau.spark.testing.DataFrameSuiteBase
import org.scalatest.funsuite.AnyFunSuite


class CustomerIncomeReportTest extends AnyFunSuite with DataFrameSuiteBase {

  test("Produced report aligns with golden set") {
    val paymentsFilePath = getClass.getResource("/payments.csv").getPath
    val exchangeRateFilePath = getClass.getResource("/exchange_rates.csv").getPath
    val payments = PaymentProcessor.loadCsv(spark, paymentsFilePath)
    val exchangeRates = PaymentProcessor.loadCsv(spark, exchangeRateFilePath)

    val producedReport = CustomerIncomeReport.run(payments, exchangeRates)

    val expectedReportFilePath = getClass.getResource("/customer_income_report.csv").getPath
    val expectedReport = PaymentProcessor.loadCsv(spark, expectedReportFilePath)
    assertSmallDataFrameDataEquals(producedReport, expectedReport)
  }
}
