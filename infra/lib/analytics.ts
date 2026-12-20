import * as fs from 'node:fs';
import * as path from 'node:path';
import * as athena from 'aws-cdk-lib/aws-athena';
import { Construct } from 'constructs';

export interface AnalyticsProps {
  readonly database: string;
  /** SQL file whose statements become saved queries; each starts with a "-- N) Title" comment. */
  readonly queriesFile: string;
}

const ONE_GIB = 1024 * 1024 * 1024;

/** Athena workgroup with cost guardrails, plus the example queries saved in it. */
export class Analytics extends Construct {
  public readonly workgroupName = 'rust-telemetry';

  constructor(scope: Construct, id: string, props: AnalyticsProps) {
    super(scope, id);

    const wg = new athena.CfnWorkGroup(this, 'Workgroup', {
      name: this.workgroupName,
      description: 'Queries over the telemetry lake',
      state: 'ENABLED',
      // Lets CloudFormation delete the workgroup even though it contains saved queries/history.
      recursiveDeleteOption: true,
      workGroupConfiguration: {
        enforceWorkGroupConfiguration: true, // clients cannot override the limits below
        publishCloudWatchMetricsEnabled: true,
        bytesScannedCutoffPerQuery: ONE_GIB, // ~$0.005 max per query at $5/TB
        engineVersion: { selectedEngineVersion: 'AUTO' },
        managedQueryResultsConfiguration: { enabled: true }, // Athena stores/encrypts/expires results
      },
    });

    for (const q of parseQueries(props.queriesFile)) {
      const named = new athena.CfnNamedQuery(this, `Query${q.number}`, {
        name: `${q.number.padStart(2, '0')} ${q.title}`.slice(0, 128),
        description: q.title.slice(0, 1024),
        database: props.database,
        workGroup: wg.name,
        queryString: q.sql,
      });
      named.addResourceDependency(wg);
    }
  }
}

interface ParsedQuery {
  readonly number: string;
  readonly title: string;
  readonly sql: string;
}

/** Splits the SQL file into statements and takes each title from its "-- N) Title" comment. */
function parseQueries(file: string): ParsedQuery[] {
  const text = fs.readFileSync(path.resolve(file), 'utf8').replace(/\r\n/g, '\n');
  return text
    .split(/;\s*\n/)
    .map((chunk) => {
      const header = /^--\s*(\d+)\)\s*(.+)$/m.exec(chunk);
      const sql = chunk
        .split('\n')
        .filter((l) => !l.trim().startsWith('--'))
        .join('\n')
        .trim();
      return header && sql ? { number: header[1], title: header[2].trim(), sql: `${sql};` } : undefined;
    })
    .filter((q): q is ParsedQuery => q !== undefined);
}
