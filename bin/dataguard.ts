import { App } from "aws-cdk-lib";
import { DataGuardStack } from "../lib/dataguard-stack";
const app = new App();
new DataGuardStack(app, "DataGuardStack", {
  env: {
    account: process.env.CDK_DEFAULT_ACCOUNT,
    region: process.env.CDK_DEFAULT_REGION || "eu-west-2",
  },
});
