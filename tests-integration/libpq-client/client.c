#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <libpq-fe.h>

static void check_copy_both(PGconn *conn, int ok, const char *expected) {
    if (!ok) {
        fprintf(stderr, "COPY BOTH: expected %s; libpq: %s\n", expected, PQerrorMessage(conn));
        PQfinish(conn);
        exit(1);
    }
}

static void expect_frame(PGconn *conn, const char *expected, int len) {
    char *data = NULL;
    int n = PQgetCopyData(conn, &data, 0);
    check_copy_both(conn, n == len && memcmp(data, expected, len) == 0,
                    "exact CopyData payload and length");
    PQfreemem(data);
}

static void test_copy_both(PGconn *conn) {
    // Bound blocking libpq calls so a duplex deadlock fails the test.
    alarm(10);
    PGresult *res = PQexec(conn, "COPY BOTH");
    check_copy_both(conn, PQresultStatus(res) == PGRES_COPY_BOTH, "PGRES_COPY_BOTH");
    check_copy_both(conn, PQnfields(res) == 1 && PQfformat(res, 0) == 1, "one binary column");
    PQclear(res);

    // Neither side should have to finish sending before the other can read.
    expect_frame(conn, "ready", 5);
    const char payload[] = {'p', '\0', 'g', (char)0xff};
    check_copy_both(conn, PQputCopyData(conn, payload, sizeof(payload)) == 1, "PQputCopyData");
    check_copy_both(conn, PQflush(conn) == 0, "flushed CopyData");
    expect_frame(conn, payload, sizeof(payload));

    check_copy_both(conn, PQputCopyEnd(conn, NULL) == 1, "PQputCopyEnd");
    expect_frame(conn, "bye", 3);
    char *data = NULL;
    check_copy_both(conn, PQgetCopyData(conn, &data, 0) == -1, "CopyDone without a binary trailer");
    res = PQgetResult(conn);
    check_copy_both(conn, res && PQresultStatus(res) == PGRES_COMMAND_OK, "PGRES_COMMAND_OK");
    check_copy_both(conn, strcmp(PQcmdStatus(res), "COPY 3") == 0, "COPY 3");
    PQclear(res);
    check_copy_both(conn, PQgetResult(conn) == NULL && PQtransactionStatus(conn) == PQTRANS_IDLE,
                    "no more results and an idle connection");
    alarm(0);
    printf("COPY BOTH passed\n");
}

int main(int argc, char **argv) {
    const char *conninfo = "host=127.0.0.1 port=5432 dbname=testdb user=postgres password=pencil";
    PGconn *conn;
    PGresult *res;
    int nFields;
    int i, j;

    if (argc > 1) {
        conninfo = argv[1];
    }

    conn = PQconnectdb(conninfo);

    if (PQstatus(conn) != CONNECTION_OK) {
        fprintf(stderr, "Connection to database failed: %s", PQerrorMessage(conn));
        PQfinish(conn);
        exit(1);
    }

    res = PQexec(conn, "SELECT * FROM testtable");
    if (PQresultStatus(res) != PGRES_TUPLES_OK) {
        fprintf(stderr, "SELECT failed: %s", PQerrorMessage(conn));
        PQclear(res);
        PQfinish(conn);
        exit(1);
    }

    nFields = PQnfields(res);

    if (nFields != 5) {
        fprintf(stderr, "Expected 5 columns, got %d\n", nFields);
        PQclear(res);
        PQfinish(conn);
        exit(1);
    }

    int nTuples = PQntuples(res);
    if (nTuples != 3) {
        fprintf(stderr, "Expected 3 rows, got %d\n", nTuples);
        PQclear(res);
        PQfinish(conn);
        exit(1);
    }

    for (i = 0; i < nTuples; i++) {
        for (j = 0; j < nFields; j++) {
            printf("%s", PQgetvalue(res, i, j));
        }
        printf("\n");
    }

    PQclear(res);

    res = PQexec(conn, "COPY (SELECT * FROM testtable) TO STDOUT (FORMAT binary)");
    if (PQresultStatus(res) != PGRES_COPY_OUT) {
        fprintf(stderr, "COPY failed: %s", PQerrorMessage(conn));
        PQclear(res);
        PQfinish(conn);
        exit(1);
    }
    PQclear(res);

    char *copyData;
    int copyLen;
    int rowCount = 0;
    int colCount = 0;

    printf("\nBinary COPY data.\n");

    while ((copyLen = PQgetCopyData(conn, &copyData, 0)) > 0) {
        rowCount++;
        if (rowCount == 1) {
            int offset = 19;
            colCount = ntohs(*(int16_t*)(copyData + offset));
            if (colCount != 5) {
                fprintf(stderr, "Expected 5 columns in binary COPY, got %d\n", colCount);
                PQfreemem(copyData);
                PQfinish(conn);
                exit(1);
            }
        } else if (rowCount == 4 && (copyLen != 2 || memcmp(copyData, "\xff\xff", 2) != 0)) {
            fprintf(stderr, "Expected binary COPY trailer after three rows\n");
            PQfreemem(copyData);
            PQfinish(conn);
            exit(1);
        }
        PQfreemem(copyData);
    }

    if (copyLen == -1) {
        res = PQgetResult(conn);
        if (!res || PQresultStatus(res) != PGRES_COMMAND_OK || strcmp(PQcmdStatus(res), "COPY 3") != 0) {
            fprintf(stderr, "Expected COPY 3 excluding the binary trailer\n");
            PQclear(res);
            PQfinish(conn);
            exit(1);
        }
        PQclear(res);
    } else if (copyLen == -2) {
        fprintf(stderr, "COPY read failed: %s", PQerrorMessage(conn));
        PQfinish(conn);
        exit(1);
    }

    if (rowCount != 4) {
        fprintf(stderr, "Expected 4 messages in binary COPY stream (header+row1, row2, row3, trailer), got %d\n", rowCount);
        PQfinish(conn);
        exit(1);
    }

    test_copy_both(conn);

    // Reuse the same connection after COPY BOTH.
    res = PQexec(conn, "INSERT INTO testtable VALUES (1);");
    if (PQresultStatus(res) != PGRES_COMMAND_OK) {
        fprintf(stderr, "INSERT failed: %s", PQerrorMessage(conn));
        PQclear(res);
        PQfinish(conn);
        exit(1);
    }

    PQclear(res);

    const char *stmtName = "get_by_id";
    const char *query = "SELECT * FROM testtable WHERE id = $1";
    int nParams = 1;
    const char *paramValues[1];
    int paramLengths[1];
    int paramFormats[1];
    int resultFormat = 0;

    res = PQprepare(conn, stmtName, query, nParams, NULL);
    if (PQresultStatus(res) != PGRES_COMMAND_OK) {
        fprintf(stderr, "PREPARE failed: %s", PQerrorMessage(conn));
        PQclear(res);
        PQfinish(conn);
        exit(1);
    }
    PQclear(res);

    res = PQdescribePrepared(conn, stmtName);
    if (PQresultStatus(res) != PGRES_COMMAND_OK) {
        fprintf(stderr, "DESCRIBE failed: %s", PQerrorMessage(conn));
        PQclear(res);
        PQfinish(conn);
        exit(1);
    }

    int nFieldsPrepared = PQnfields(res);
    PQclear(res);

    char paramValue[16];
    snprintf(paramValue, sizeof(paramValue), "%d", 0);
    paramValues[0] = paramValue;
    paramLengths[0] = 0;
    paramFormats[0] = 0;

    res = PQexecPrepared(conn, stmtName, nParams, paramValues, paramLengths, paramFormats, resultFormat);
    if (PQresultStatus(res) != PGRES_TUPLES_OK) {
        fprintf(stderr, "EXECUTE failed: %s", PQerrorMessage(conn));
        PQclear(res);
        PQfinish(conn);
        exit(1);
    }

    int nFieldsExecuted = PQnfields(res);
    if (nFieldsExecuted != nFieldsPrepared) {
        fprintf(stderr, "Column count mismatch: describe=%d, execute=%d\n", nFieldsPrepared, nFieldsExecuted);
        PQclear(res);
        PQfinish(conn);
        exit(1);
    }

    int nTuplesExecuted = PQntuples(res);
    if (nTuplesExecuted != 3) {
        fprintf(stderr, "Expected 3 rows, got %d\n", nTuplesExecuted);
        PQclear(res);
        PQfinish(conn);
        exit(1);
    }

    for (i = 0; i < nTuplesExecuted; i++) {
        for (j = 0; j < nFieldsExecuted; j++) {
            printf("%s", PQgetvalue(res, i, j));
        }
        printf("\n");
    }

    PQclear(res);
    PQfinish(conn);

    return 0;
}
