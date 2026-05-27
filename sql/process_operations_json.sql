
CREATE OR ALTER PROCEDURE dbo.usp_ProcessLogisticOperationsJson
(
    @OperationsJson NVARCHAR(MAX),
    @BatchId UNIQUEIDENTIFIER = NULL
)
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    DECLARE @CurrentBatchId UNIQUEIDENTIFIER = ISNULL(@BatchId, NEWID());
    DECLARE @NowUtc DATETIME2(3) = SYSUTCDATETIME();
    DECLARE @InsertedRows INT = 0;

    BEGIN TRY
        IF @OperationsJson IS NULL
           OR ISJSON(@OperationsJson) <> 1
        BEGIN
            THROW 50001, 'El payload recibido no es un JSON valido.', 1;
        END;

        CREATE TABLE #OperationsStage
        (
            OperationId BIGINT NOT NULL,
            ExternalReference NVARCHAR(80) NOT NULL,
            OperationType NVARCHAR(30) NOT NULL,
            CustomerId BIGINT NOT NULL,
            OriginWarehouseId INT NOT NULL,
            DestinationWarehouseId INT NOT NULL,
            Amount DECIMAL(18, 2) NOT NULL,
            CurrencyCode CHAR(3) NOT NULL,
            OperationDateUtc DATETIME2(3) NOT NULL,
            Status NVARCHAR(30) NOT NULL,
            RawPayload NVARCHAR(MAX) NULL
        );

        INSERT INTO #OperationsStage
        (
            OperationId,
            ExternalReference,
            OperationType,
            CustomerId,
            OriginWarehouseId,
            DestinationWarehouseId,
            Amount,
            CurrencyCode,
            OperationDateUtc,
            Status,
            RawPayload
        )
        SELECT
            OperationId,
            ExternalReference,
            OperationType,
            CustomerId,
            OriginWarehouseId,
            DestinationWarehouseId,
            Amount,
            CurrencyCode,
            OperationDateUtc,
            Status,
            RawPayload
        FROM OPENJSON(@OperationsJson)
        WITH
        (
            OperationId BIGINT 'strict $.operationId',
            ExternalReference NVARCHAR(80) 'strict $.externalReference',
            OperationType NVARCHAR(30) 'strict $.operationType',
            CustomerId BIGINT 'strict $.customerId',
            OriginWarehouseId INT 'strict $.originWarehouseId',
            DestinationWarehouseId INT 'strict $.destinationWarehouseId',
            Amount DECIMAL(18, 2) 'strict $.amount',
            CurrencyCode CHAR(3) 'strict $.currencyCode',
            OperationDateUtc DATETIME2(3) 'strict $.operationDateUtc',
            Status NVARCHAR(30) 'strict $.status',
            RawPayload NVARCHAR(MAX) '$' AS JSON
        ) AS JsonOperations;

        CREATE CLUSTERED INDEX IX_OperationsStage_OperationId
            ON #OperationsStage (OperationId);

        IF NOT EXISTS (SELECT 1 FROM #OperationsStage)
        BEGIN
            THROW 50002, 'El arreglo JSON no contiene operaciones para procesar.', 1;
        END;

        IF EXISTS
        (
            SELECT 1
            FROM #OperationsStage
            WHERE Amount <= 0
               OR LTRIM(RTRIM(ExternalReference)) = ''
        )
        BEGIN
            THROW 50003, 'Existen operaciones con datos obligatorios invalidos.', 1;
        END;

        IF EXISTS
        (
            SELECT 1
            FROM #OperationsStage
            WHERE OriginWarehouseId = DestinationWarehouseId
        )
        BEGIN
            THROW 50004, 'Existen operaciones con bodega origen igual a bodega destino.', 1;
        END;

        IF EXISTS
        (
            SELECT 1
            FROM #OperationsStage
            WHERE OperationType NOT IN ('CREATE', 'UPDATE', 'CANCEL')
        )
        BEGIN
            THROW 50005, 'Existen operaciones con OperationType no permitido.', 1;
        END;

        IF EXISTS
        (
            SELECT 1
            FROM #OperationsStage
            WHERE Status NOT IN ('PENDING', 'PROCESSED', 'REJECTED')
        )
        BEGIN
            THROW 50006, 'Existen operaciones con Status no permitido.', 1;
        END;

        IF EXISTS
        (
            SELECT OperationId
            FROM #OperationsStage
            GROUP BY OperationId
            HAVING COUNT(*) > 1
        )
        BEGIN
            THROW 50007, 'El lote contiene OperationId duplicados.', 1;
        END;

        BEGIN TRANSACTION;

            IF EXISTS
            (
                SELECT 1
                FROM #OperationsStage AS S
                INNER JOIN dbo.LogisticOperations AS T WITH (UPDLOCK, HOLDLOCK)
                    ON T.OperationId = S.OperationId
            )
            BEGIN
                THROW 50008, 'Una o mas operaciones ya existen en la tabla destino.', 1;
            END;

            INSERT INTO dbo.LogisticOperations
            (
                BatchId,
                OperationId,
                ExternalReference,
                OperationType,
                CustomerId,
                OriginWarehouseId,
                DestinationWarehouseId,
                Amount,
                CurrencyCode,
                OperationDateUtc,
                Status,
                RawPayload,
                CreatedAtUtc
            )
            SELECT
                @CurrentBatchId,
                S.OperationId,
                S.ExternalReference,
                S.OperationType,
                S.CustomerId,
                S.OriginWarehouseId,
                S.DestinationWarehouseId,
                S.Amount,
                S.CurrencyCode,
                S.OperationDateUtc,
                S.Status,
                S.RawPayload,
                @NowUtc
            FROM #OperationsStage AS S;

            SET @InsertedRows = @@ROWCOUNT;

        COMMIT TRANSACTION;

        SELECT
            @CurrentBatchId AS BatchId,
            @InsertedRows AS InsertedRows,
            @NowUtc AS ProcessedAtUtc;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0
        BEGIN
            ROLLBACK TRANSACTION;
        END;

        THROW;
    END CATCH
END;
GO
