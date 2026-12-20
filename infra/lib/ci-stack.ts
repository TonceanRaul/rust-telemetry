import { CfnOutput, Duration, Stack, StackProps, Validations } from 'aws-cdk-lib';
import * as iam from 'aws-cdk-lib/aws-iam';
import { Construct } from 'constructs';

export interface CiStackProps extends StackProps {
  /** owner/name of the GitHub repository allowed to deploy. */
  readonly githubRepo: string;
  /**
   * Prefix of the OIDC `sub` claim GitHub issues for that repo. With GitHub's immutable subjects it
   * includes the numeric owner and repo IDs (`repo:owner@id/name@id`), so a deleted repo re-created
   * under the same name by someone else can never match. Check yours with:
   *   gh api repos/<owner>/<repo>/actions/oidc/customization/sub
   */
  readonly githubSubjectPrefix: string;
  /** GitHub environment the deploy job runs in (restricted to the main branch in GitHub). */
  readonly githubEnvironment: string;
  /** CDK bootstrap qualifier (default hnb659fds). */
  readonly cdkQualifier?: string;
}

/**
 * Lets GitHub Actions deploy the app without any stored AWS keys (OpenID Connect).
 *
 * Each workflow run gets a short-lived token from GitHub, signed by GitHub, that says which repo,
 * branch or environment it runs for. AWS checks the signature and the claims below and returns
 * temporary credentials for this role (valid 1 hour).
 *
 * Kept out of the app stack on purpose: the pipeline deploys the app, but it cannot change who is
 * allowed to deploy. You deploy this stack yourself, once:
 *   npx cdk deploy RustTelemetryCi --profile rust-telemetry
 */
export class CiStack extends Stack {
  constructor(scope: Construct, id: string, props: CiStackProps) {
    super(scope, id, props);
    const qualifier = props.cdkQualifier ?? 'hnb659fds';

    const provider = new iam.OidcProviderNative(this, 'GitHubOidc', {
      url: 'https://token.actions.githubusercontent.com',
      clientIds: ['sts.amazonaws.com'],
    });

    const role = new iam.Role(this, 'DeployRole', {
      roleName: 'github-rust-telemetry-deploy',
      description: `GitHub Actions deploys from ${props.githubRepo} (environment ${props.githubEnvironment})`,
      maxSessionDuration: Duration.hours(1),
      assumedBy: new iam.WebIdentityPrincipal(provider.oidcProviderArn, {
        StringEquals: {
          'token.actions.githubusercontent.com:aud': 'sts.amazonaws.com',
          // Only jobs that run in this repo's deploy environment, not any branch, fork or PR.
          'token.actions.githubusercontent.com:sub': `${props.githubSubjectPrefix}:environment:${props.githubEnvironment}`,
        },
      }),
    });

    // The CDK way: this role can do nothing itself except step into the roles `cdk bootstrap`
    // created (publish assets, start the CloudFormation deployment).
    role.addToPolicy(
      new iam.PolicyStatement({
        sid: 'AssumeCdkBootstrapRoles',
        actions: ['sts:AssumeRole', 'sts:TagSession'],
        resources: [`arn:aws:iam::${this.account}:role/cdk-${qualifier}-*-${this.account}-${this.region}`],
      }),
    );

    Validations.of(role).acknowledge({
      id: 'AwsSolutions-IAM5',
      reason: 'Wildcard covers exactly the CDK bootstrap roles (deploy, file/image publishing, lookup) of this account and Region.',
    });

    new CfnOutput(this, 'DeployRoleArn', { value: role.roleArn });
  }
}
