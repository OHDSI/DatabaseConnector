library(testthat)

test_that("dbExecute on a JDBC connection warns about the statements it ignores", {
  connection <- new("DatabaseConnectorJdbcConnection", jConnection = rJava::.jnull(), dbms = "postgresql")
  executed <- character(0)
  local_mocked_bindings(
    lowLevelExecuteSql = function(connection, sql) {
      executed <<- c(executed, sql)
      return(1)
    },
    .package = "DatabaseConnector"
  )

  expect_warning(
    rowsAffected <- DBI::dbExecute(connection, "INSERT INTO t VALUES (1); INSERT INTO t VALUES (2);"),
    "Ignoring remaining part of query: INSERT INTO t VALUES \\(2\\)"
  )
  expect_equal(rowsAffected, 1)
  expect_equal(executed, "INSERT INTO t VALUES (1)")

  executed <- character(0)
  expect_no_warning(DBI::dbExecute(connection, "INSERT INTO t VALUES (1);"))
  expect_equal(executed, "INSERT INTO t VALUES (1)")
})
