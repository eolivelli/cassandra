#!/bin/bash
# usage: runtool.sh <run-name> [extra dsepreflight args...]  (run on dse-node-3 as root)
name=$1; shift
d=/tmp/m5b/$name; mkdir -p $d; cd $d
rm -f /tmp/paxos-reads.cql /tmp/paxos-reads-local-serial.cql /tmp/paxos-$(hostname).json
echo "\$ JAVA_HOME=<jdk17> /tmp/hcd-c47/tools/bin/dsepreflight --paxos-rollback --cql /tmp/paxos-reads.cql --json /tmp/paxos-\$(hostname).json $*"
JAVA_HOME=/usr/lib/jvm/java-17-openjdk-17.0.20.1.1-1.2.el9.alma.1.x86_64 /tmp/hcd-c47/tools/bin/dsepreflight --paxos-rollback --cql /tmp/paxos-reads.cql --json /tmp/paxos-$(hostname).json "$@" > report.txt 2> stderr.txt
echo "exit code: $?" | tee exit.txt
cp -p /tmp/paxos-reads.cql /tmp/paxos-reads-local-serial.cql /tmp/paxos-$(hostname).json $d/ 2>/dev/null
ls -la $d
