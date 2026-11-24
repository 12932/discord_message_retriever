"""One-time AWS setup for `discord-attachment-compress --spot`. Run once, with admin credentials.

    uv run --extra spot python scripts/spot_setup.py [--region us-west-2]

Creates, all tagged purpose=spot-compress:
  - security group `spot-compress-worker`: tcp/443 in. The worker answers nothing without
    the per-run secret, and the client trusts only the per-run certificate.
  - IAM user `spot-compress`: its only permission is to assume the role below. Its access
    key is written straight into the env file and never printed.
  - IAM role `spot-compress-runner`: may launch only spot-compress-tagged instances of a few
    instance types, only from Debian's official images, only into that security group, and
    terminate only instances carrying that tag. No PassRole: the worker needs no AWS access.

Admin credentials come from the usual boto3 chain (env, profile, SSO); failing that, from
`aws configure export-credentials`, which covers an `aws login` console session.
"""

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

import boto3
from loguru import logger

DEBIAN_ACCOUNT = "136693071363"  # the Debian cloud team; its AMIs report ec2:Owner=amazon, so match the account
USER, ROLE, SG_NAME, TAG = "spot-compress", "spot-compress-runner", "spot-compress-worker", "spot-compress"
INSTANCE_TYPES = ["c8a.*", "c9g.*", "c8g.*", "t9g.*"]
DEFAULT_ENV = Path(__file__).resolve().parents[1] / ".env"  # the project's own, gitignored


def admin_session(region):
    session = boto3.Session(region_name=region)
    if session.get_credentials() is not None:
        return session
    exported = subprocess.run(["aws", "configure", "export-credentials", "--format", "process"], capture_output=True, text=True)
    if exported.returncode:
        sys.exit("No admin credentials found: configure a profile, or run `aws login` first")
    c = json.loads(exported.stdout)
    return boto3.Session(
        aws_access_key_id=c["AccessKeyId"],
        aws_secret_access_key=c["SecretAccessKey"],
        aws_session_token=c.get("SessionToken"),
        region_name=region,
    )


def runner_policy(region, account, sg):
    arn = lambda kind: f"arn:aws:ec2:{region}:{account}:{kind}"  # noqa: E731
    return {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Sid": "ReadOnly",
                "Effect": "Allow",
                "Resource": "*",
                "Action": [
                    "ec2:DescribeInstances",
                    "ec2:DescribeInstanceTypes",
                    "ec2:DescribeSpotPriceHistory",
                    "ec2:DescribeSubnets",
                    "ec2:DescribeImages",
                ],
            },
            {
                "Sid": "LaunchTaggedAllowedTypes",
                "Effect": "Allow",
                "Action": "ec2:RunInstances",
                "Resource": arn("instance/*"),
                "Condition": {
                    "StringEquals": {"aws:RequestTag/purpose": TAG},
                    "StringLike": {"ec2:InstanceType": INSTANCE_TYPES},
                    "ForAllValues:StringEquals": {"aws:TagKeys": ["purpose", "Name"]},
                },
            },
            {
                "Sid": "LaunchDebianImagesOnly",
                "Effect": "Allow",
                "Action": "ec2:RunInstances",
                "Resource": f"arn:aws:ec2:{region}::image/*",
                "Condition": {"StringEquals": {"aws:ResourceAccount": DEBIAN_ACCOUNT}},
            },
            {
                "Sid": "LaunchSupportingResources",
                "Effect": "Allow",
                "Action": "ec2:RunInstances",
                "Resource": [
                    arn("subnet/*"),
                    arn("network-interface/*"),
                    arn("volume/*"),
                    arn("spot-instances-request/*"),
                    arn(f"security-group/{sg}"),
                ],
            },
            {
                "Sid": "TagOnlyAtLaunch",
                "Effect": "Allow",
                "Action": "ec2:CreateTags",
                "Resource": arn("*/*"),
                "Condition": {"StringEquals": {"ec2:CreateAction": "RunInstances"}},
            },
            {
                "Sid": "TerminateOnlyOurs",
                "Effect": "Allow",
                "Action": "ec2:TerminateInstances",
                "Resource": arn("instance/*"),
                "Condition": {"StringEquals": {"aws:ResourceTag/purpose": TAG}},
            },
        ],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--region", default="us-west-2")
    parser.add_argument("--env-file", default=str(DEFAULT_ENV))
    args = parser.parse_args()
    env_file = Path(args.env_file)
    if env_file.exists():
        sys.exit(f"{env_file} already exists; remove it first if you really mean to create a second key")

    session = admin_session(args.region)
    account = session.client("sts").get_caller_identity()["Account"]
    iam, ec2 = session.client("iam"), session.client("ec2")

    vpc = ec2.describe_vpcs(Filters=[{"Name": "is-default", "Values": ["true"]}])["Vpcs"][0]["VpcId"]
    sg = ec2.create_security_group(
        GroupName=SG_NAME,
        Description="spot-compress worker: HTTPS (per-run secret header + pinned cert)",
        VpcId=vpc,
        TagSpecifications=[
            {"ResourceType": "security-group", "Tags": [{"Key": "purpose", "Value": TAG}, {"Key": "Name", "Value": SG_NAME}]}
        ],
    )["GroupId"]
    ec2.authorize_security_group_ingress(
        GroupId=sg,
        IpPermissions=[
            {
                "IpProtocol": "tcp",
                "FromPort": 443,
                "ToPort": 443,
                "IpRanges": [{"CidrIp": "0.0.0.0/0", "Description": "spot-compress worker"}],
            }
        ],
    )
    logger.info(f"security group {sg}")

    role_arn = f"arn:aws:iam::{account}:role/{ROLE}"
    user_arn = iam.create_user(UserName=USER, Tags=[{"Key": "purpose", "Value": TAG}])["User"]["Arn"]
    iam.put_user_policy(
        UserName=USER,
        PolicyName="assume-runner-only",
        PolicyDocument=json.dumps(
            {"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": "sts:AssumeRole", "Resource": role_arn}]}
        ),
    )
    logger.info(f"user {user_arn}")

    trust = {"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Principal": {"AWS": user_arn}, "Action": "sts:AssumeRole"}]}
    for _ in range(24):  # a brand-new user takes a few seconds to become a valid principal
        try:
            iam.create_role(
                RoleName=ROLE,
                MaxSessionDuration=3600,
                AssumeRolePolicyDocument=json.dumps(trust),
                Description="spot-compress: launch/terminate tagged spot workers only",
                Tags=[{"Key": "purpose", "Value": TAG}],
            )
            break
        except iam.exceptions.MalformedPolicyDocumentException:
            time.sleep(5)
    iam.put_role_policy(RoleName=ROLE, PolicyName=ROLE, PolicyDocument=json.dumps(runner_policy(args.region, account, sg)))
    logger.info(f"role {role_arn}")

    key = iam.create_access_key(UserName=USER)["AccessKey"]
    env_file.parent.mkdir(parents=True, exist_ok=True)
    env_file.write_text(
        f"AWS_ACCESS_KEY_ID={key['AccessKeyId']}\nAWS_SECRET_ACCESS_KEY={key['SecretAccessKey']}\n"
        f"SPOT_COMPRESS_ROLE_ARN={role_arn}\nSPOT_COMPRESS_SG={sg}\nSPOT_COMPRESS_REGION={args.region}\n",
        encoding="utf-8",
    )
    if os.name == "nt":
        subprocess.run(["icacls", str(env_file), "/inheritance:r", "/grant:r", f"{os.environ['USERNAME']}:F"], capture_output=True)
    else:
        env_file.chmod(0o600)
    logger.info(f"wrote {env_file} (key ...{key['AccessKeyId'][-4:]}); it is gitignored - never commit it")


if __name__ == "__main__":
    main()
