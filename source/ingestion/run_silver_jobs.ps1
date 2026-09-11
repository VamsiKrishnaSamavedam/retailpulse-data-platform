$tables = @(
    "customers",
    "products",
    "orders",
    "order_items",
    "payments",
    "shipments"
)

foreach ($table in $tables) {

    Write-Host "Starting Bronze -> Silver for $table"

    $arguments = @{
        "--S3_BUCKET" = "retailpulse-data-bronze-bucket"
        "--TABLE_NAME" = $table
    }

    $json = $arguments | ConvertTo-Json -Compress

    $tempFile = ".\glue_args_$table.json"

    $json | Set-Content `
        -Path $tempFile `
        -Encoding ascii

    aws glue start-job-run `
        --job-name retailpulse_bronze_to_silver `
        --arguments "file://glue_args_$table.json"

    Remove-Item $tempFile

    Write-Host ""
}