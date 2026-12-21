import { Stack } from 'aws-cdk-lib';
import * as glue from 'aws-cdk-lib/aws-glue';
import * as s3 from 'aws-cdk-lib/aws-s3';
import { Construct } from 'constructs';

export interface CatalogProps {
  readonly bucket: s3.IBucket;
}

type Column = glue.CfnTable.ColumnProperty;

/**
 * Columns written by the Rust sink. MUST match crates/sink/src/writer.rs (schema()).
 * Changing a type here without changing the writer makes Athena return errors or nulls.
 */
const VEHICLE_COLUMNS: Column[] = [
  { name: 'event_id', type: 'string' },
  { name: 'vehicle_id', type: 'string' },
  { name: 'event_time', type: 'timestamp' },
  { name: 'lat', type: 'double' },
  { name: 'lon', type: 'double' },
  { name: 'speed_kmh', type: 'float' },
  { name: 'battery_pct', type: 'float' },
  { name: 'motor_temp_c', type: 'float' },
  { name: 'odometer_km', type: 'double' },
  { name: 'status', type: 'string' },
  { name: 'schema_version', type: 'int' },
  { name: 'kafka_partition', type: 'int' },
  { name: 'kafka_offset', type: 'bigint' },
  { name: 'kafka_time', type: 'timestamp' },
  { name: 'ingest_time', type: 'timestamp' },
];

const ERROR_COLUMNS: Column[] = [
  { name: 'kafka_partition', type: 'int' },
  { name: 'kafka_offset', type: 'bigint' },
  { name: 'kafka_time_ms', type: 'bigint' },
  { name: 'key', type: 'string' },
  { name: 'error', type: 'string' },
  { name: 'raw', type: 'string' },
  { name: 'ingest_time_ms', type: 'bigint' },
];

/** Partition projection: Athena derives partitions from these rules, so no crawler is needed. */
const dayProjection = {
  'projection.enabled': 'true',
  'projection.dt.type': 'date',
  'projection.dt.format': 'yyyy-MM-dd',
  'projection.dt.range': '2026-12-01,NOW',
  'projection.dt.interval': '1',
  'projection.dt.interval.unit': 'DAYS',
};

/** Glue Data Catalog: database "telemetry" with the tables "vehicles", "errors" and "replays". */
export class Catalog extends Construct {
  public static readonly DATABASE = 'telemetry';

  constructor(scope: Construct, id: string, props: CatalogProps) {
    super(scope, id);
    const catalogId = Stack.of(this).account;
    const root = `s3://${props.bucket.bucketName}`;

    const db = new glue.CfnDatabase(this, 'Database', {
      catalogId,
      databaseInput: { name: Catalog.DATABASE, description: 'Vehicle telemetry lake written by the Rust sink' },
    });

    const vehicles = new glue.CfnTable(this, 'VehiclesTable', {
      catalogId,
      databaseName: Catalog.DATABASE,
      tableInput: {
        name: 'vehicles',
        description: 'One row per vehicle reading (at-least-once: dedupe on event_id)',
        tableType: 'EXTERNAL_TABLE',
        partitionKeys: [
          { name: 'dt', type: 'string' },
          { name: 'hour', type: 'string' },
        ],
        parameters: {
          EXTERNAL: 'TRUE',
          classification: 'parquet',
          ...dayProjection,
          'projection.hour.type': 'integer',
          'projection.hour.range': '0,23',
          'projection.hour.digits': '2',
          // ${dt} and ${hour} are Athena placeholders, not TypeScript interpolation.
          'storage.location.template': root + '/vehicles/dt=${dt}/hour=${hour}/',
        },
        storageDescriptor: {
          columns: VEHICLE_COLUMNS,
          location: `${root}/vehicles/`,
          inputFormat: 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat',
          outputFormat: 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat',
          serdeInfo: { serializationLibrary: 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe' },
        },
      },
    });

    const errors = new glue.CfnTable(this, 'ErrorsTable', {
      catalogId,
      databaseName: Catalog.DATABASE,
      tableInput: {
        name: 'errors',
        description: 'Messages the sink could not accept, with the reason and the raw payload',
        tableType: 'EXTERNAL_TABLE',
        partitionKeys: [{ name: 'dt', type: 'string' }],
        parameters: {
          EXTERNAL: 'TRUE',
          classification: 'json',
          ...dayProjection,
          'storage.location.template': root + '/errors/dt=${dt}/',
        },
        storageDescriptor: {
          columns: ERROR_COLUMNS,
          location: `${root}/errors/`,
          inputFormat: 'org.apache.hadoop.mapred.TextInputFormat',
          outputFormat: 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat',
          serdeInfo: { serializationLibrary: 'org.openx.data.jsonserde.JsonSerDe' },
        },
      },
    });

    // Output of `sink replay` (deploy/fleet.ps1 replay): same columns as vehicles, one folder per run.
    // replay_id is "injected": Athena takes it from the query, so every query must say
    // WHERE replay_id = '...' (it then reads only that run's folder).
    const replays = new glue.CfnTable(this, 'ReplaysTable', {
      catalogId,
      databaseName: Catalog.DATABASE,
      tableInput: {
        name: 'replays',
        description: 'Re-processed time windows (sink replay). Query with WHERE replay_id = ...',
        tableType: 'EXTERNAL_TABLE',
        partitionKeys: [
          { name: 'replay_id', type: 'string' },
          { name: 'dt', type: 'string' },
          { name: 'hour', type: 'string' },
        ],
        parameters: {
          EXTERNAL: 'TRUE',
          classification: 'parquet',
          ...dayProjection,
          'projection.replay_id.type': 'injected',
          'projection.hour.type': 'integer',
          'projection.hour.range': '0,23',
          'projection.hour.digits': '2',
          'storage.location.template': root + '/replays/${replay_id}/vehicles/dt=${dt}/hour=${hour}/',
        },
        storageDescriptor: {
          columns: VEHICLE_COLUMNS,
          location: `${root}/replays/`,
          inputFormat: 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat',
          outputFormat: 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat',
          serdeInfo: { serializationLibrary: 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe' },
        },
      },
    });

    // Tables reference the database by name only, so tell CloudFormation the creation order.
    vehicles.addResourceDependency(db);
    errors.addResourceDependency(db);
    replays.addResourceDependency(db);
  }
}
