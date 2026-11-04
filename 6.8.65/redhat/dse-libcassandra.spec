%global username cassandra

%define relname %{name}-%{version}
%define cass_name apache-cassandra-%{version}
%define dsename dse
%define dserel %{dsename}-%{dseversion}
%define __jar_repack %{nil}

Name:           dse-libcassandra
Version:        %{dseversion}
Release:        %{dserelease}
Summary:        This package contains the dse cassandra libraries.

Group:          Development/Libraries
License:        Apache Software License
URL:            http://cassandra.apache.org/
BuildRoot:      %{_tmppath}/%{relname}-root-%(%{__id_u} -n)

BuildArch:      noarch

Conflicts:      cassandra
Conflicts:      apache-cassandra
Obsoletes:      cassandra07

#BuildRequires:  python26

# DSP-22961 - use below for rpm >= 4.13
# see https://rpm-software-management.github.io/rpm/manual/boolean_dependencies.html
# Requires:       (python2 >= 2.7 or python3 >= 3.6)

Requires:       python(abi) >= 2.7
Requires(pre):  user(cassandra)
Requires(pre):  group(cassandra)
Requires(pre):  shadow-utils
Provides:       user(cassandra)
Provides:       group(cassandra)

BuildArch:      noarch

# Don't examine the .so files we bundle for dependencies
AutoReqProv:    no

%description
The DataStax Enterprise package includes a production-certified version
of Apache Cassandra along with built-in analytics, enterprise search,
graph and enterprise-grade security.

This package contains the dse cassandra libraries.

%prep

%install
%{__rm} -rf %{buildroot}
mkdir -p %{buildroot}%{_datadir}/cassandra
mkdir -p %{buildroot}%{_datadir}/%{dsename}/cassandra/lib
mkdir -p %{buildroot}%{_datadir}/%{dsename}/cassandra/tools/lib
mkdir -p %{buildroot}%{_datadir}/%{dsename}/cassandra/pylib
mkdir -p %{buildroot}%{_sysconfdir}/security/limits.d/
mkdir -p %{buildroot}%{_sysconfdir}/%{dsename}/cassandra
mkdir -p %{buildroot}%{_prefix}/sbin
mkdir -p %{buildroot}%{_prefix}/bin

# copy over configurations and env setup
cp -pr resources/cassandra/conf/* %{buildroot}%{_sysconfdir}/%{dsename}/cassandra/
cp -pr resources/cassandra/lib/* %{buildroot}%{_datadir}/%{dsename}/cassandra/lib/
cp -pr resources/cassandra/pylib/* %{buildroot}%{_datadir}/%{dsename}/cassandra/pylib/
cp -p packaging-common/cassandra.conf %{buildroot}%{_sysconfdir}/security/limits.d/
cp -p resources/cassandra/bin/cassandra.in.sh %{buildroot}%{_datadir}/cassandra/

cp -p resources/cassandra/bin/cassandra %{buildroot}%{_prefix}/sbin/

# copy the rest to usr
cp -p resources/cassandra/bin/* %{buildroot}%{_prefix}/bin/
# remove cassandra.in.sh in %{_prefix}/bin
rm -f %{buildroot}%{_prefix}/bin/cassandra.in.sh
rm -f %{buildroot}%{_prefix}/bin/cassandra
# overwrite nodetool with dse version
cp -p \
    resources/cassandra/bin/nodetool \
    resources/cassandra/tools/bin/{sstableexpiredblockers,sstabledump,sstablelevelreset,sstablemetadata,sstablepartitions,compaction-stress} \
    resources/cassandra/tools/bin/{sstableofflinerelevel,sstablerepairedset,sstablesplit,token-generator} \
    %{buildroot}%{_prefix}/bin/


#cqlsh
cp resources/cassandra/bin/cqlsh %{buildroot}%{_prefix}/bin/
cp resources/cassandra/bin/cqlsh.py %{buildroot}%{_prefix}/bin/
cp resources/cassandra/bin/dsecqlsh.py %{buildroot}%{_prefix}/bin/

#cqlstress examples
cp resources/cassandra/tools/cqlstress*.yaml %{buildroot}%{_datadir}/%{dsename}/cassandra/tools/

# stress tool
cp -p resources/cassandra/tools/bin/cassandra-stress %{buildroot}%{_prefix}/bin/
cp -p resources/cassandra/tools/bin/cassandra-stressd %{buildroot}%{_prefix}/bin/
cp -p resources/cassandra/tools/lib/stress.jar %{buildroot}%{_datadir}/%{dsename}/cassandra/tools/lib/

# Handle the case of interim SNAPHOST builds
if ls resources/cassandra/lib/*cassandra-*bdp1*jar; then
    cp resources/cassandra/lib/*cassandra-*bdp1*jar %{buildroot}%{_datadir}/%{dsename}/cassandra/lib/
fi

# create the storage layout
mkdir -p %{buildroot}%{_localstatedir}/lib/cassandra/commitlog
mkdir -p %{buildroot}%{_localstatedir}/lib/cassandra/data
mkdir -p %{buildroot}%{_localstatedir}/lib/cassandra/saved_caches
mkdir -p %{buildroot}%{_localstatedir}/run/cassandra
mkdir -p %{buildroot}%{_localstatedir}/log/cassandra

for exec in \
  %{buildroot}%{_prefix}/bin/cassandra-stress \
  %{buildroot}%{_prefix}/bin/cassandra-stressd \
  %{buildroot}%{_prefix}/bin/cqlsh \
  %{buildroot}%{_prefix}/bin/cqlsh.py \
  %{buildroot}%{_prefix}/bin/dsecqlsh.py \
  %{buildroot}%{_prefix}/bin/debug-cql \
  %{buildroot}%{_prefix}/bin/nodetool \
  %{buildroot}%{_prefix}/bin/sstableexpiredblockers \
  %{buildroot}%{_prefix}/bin/sstablelevelreset \
  %{buildroot}%{_prefix}/bin/compaction-stress \
  %{buildroot}%{_prefix}/bin/sstableloader \
  %{buildroot}%{_prefix}/bin/nodesync \
  %{buildroot}%{_prefix}/bin/sstabledowngrade \
  %{buildroot}%{_prefix}/bin/sstablemetadata \
  %{buildroot}%{_prefix}/bin/sstableofflinerelevel \
  %{buildroot}%{_prefix}/bin/sstablepartitions \
  %{buildroot}%{_prefix}/bin/sstablerepairedset \
  %{buildroot}%{_prefix}/bin/sstablescrub \
  %{buildroot}%{_prefix}/bin/sstableupgrade \
  %{buildroot}%{_prefix}/bin/sstablesplit \
  %{buildroot}%{_prefix}/bin/sstableutil \
  %{buildroot}%{_prefix}/bin/sstableverify \
  %{buildroot}%{_prefix}/bin/stop-server \
  %{buildroot}%{_prefix}/bin/token-generator \
  %{buildroot}%{_prefix}/sbin/cassandra \
  %{buildroot}%{_datadir}/cassandra/*.sh \
  %{buildroot}%{_sysconfdir}/%{dsename}/cassandra/*.sh
do
  chmod 0755 $exec
done

chmod 0750 %{buildroot}%{_localstatedir}/lib/cassandra*

%clean
%{__rm} -rf %{buildroot}

%pre
if [ -d %{_datadir}/%{dsename}/backups ]; then
  echo "%{_datadir}/%{dsename}/backups exists, indicating a prior standalone installation. Please remove that first"
  exit 1
fi
getent group %{username} >/dev/null || groupadd -r %{username}
getent passwd %{username} >/dev/null || \
useradd -d %{_localstatedir}/lib/cassandra -g %{username} -M -r %{username}
exit 0

%post
cd %{_datadir}/%{dsename}/cassandra/lib
grep "release 5" %{_sysconfdir}/redhat-release > /dev/null 2> /dev/null
if [ $? -eq 0 ]; then
  # Put old snappy file in place for old Linux distros. Basically
  # rename the newer version out of the way.
  if [ -f snappy-java-1.0.5.jar ]; then
    if [ -f snappy-java-1.0.5.jar.backup ]; then
      %{__rm} -f snappy-java-1.0.5.jar.backup
    fi
    %{__mv} snappy-java-1.0.5.jar snappy-java-1.0.5.jar.backup
  fi
else
  # Move old version of snappy out of the way on modern Linux versions
  if [ -f snappy-java-1.0.5.jar ]; then
    if [ -f snappy-java-1.0.4.1.jar ]; then
      if [ -f snappy-java-1.0.4.1.jar.backup ]; then
        %{__rm} -f snappy-java-1.0.4.1.jar.backup
      fi
      %{__mv} snappy-java-1.0.4.1.jar snappy-java-1.0.4.1.jar.backup
    fi
  fi
fi
exit 0

%preun
if [ "$1" = "0" ]; then
  # restore original snappy files so package management is happy on removal
  cd %{_datadir}/%{dsename}/cassandra/lib
  if [ -f snappy-java-1.0.5.jar.backup ]; then
    if [ -f snappy-java-1.0.5.jar ]; then
      %{__rm} -f snappy-java-1.0.5.jar
    fi
    %{__mv} snappy-java-1.0.5.jar.backup snappy-java-1.0.5.jar
  fi
  if [ -f snappy-java-1.0.4.1.jar.backup ]; then
    if [ -f snappy-java-1.0.4.1.jar ]; then
      %{__rm} -f snappy-java-1.0.4.1.jar
    fi
    %{__mv} snappy-java-1.0.4.1.jar.backup snappy-java-1.0.4.1.jar
  fi
fi
exit 0

%files
%defattr(-,%{username},%{username},0755)
%doc resources/cassandra/CHANGES.txt resources/cassandra/LICENSE.txt resources/cassandra/NEWS.txt resources/cassandra/NOTICE.txt resources/cassandra/README.asc resources/cassandra/conf/cqlshrc.sample resources/cassandra/conf/cqlshrc.sample.kerberos resources/cassandra/conf/cqlshrc.sample.kerberos_ssl resources/cassandra/conf/cqlshrc.sample.ssl resources/cassandra/doc/cql3/CQL.css resources/cassandra/doc/cql3/CQL.html
%attr(-,root,root) %{_prefix}/bin/cassandra-stress
%attr(-,root,root) %{_prefix}/bin/cassandra-stressd
%attr(-,root,root) %{_prefix}/bin/cqlsh
%attr(-,root,root) %{_prefix}/bin/cqlsh.py
%attr(-,root,root) %{_prefix}/bin/dsecqlsh.py
%attr(-,root,root) %{_prefix}/bin/debug-cql
%attr(-,root,root) %{_prefix}/bin/nodetool
%attr(-,root,root) %{_prefix}/bin/sstableexpiredblockers
%attr(-,root,root) %{_prefix}/bin/compaction-stress
%attr(-,root,root) %{_prefix}/bin/sstabledump
%attr(-,root,root) %{_prefix}/bin/sstablelevelreset
%attr(-,root,root) %{_prefix}/bin/sstableloader
%attr(-,root,root) %{_prefix}/bin/nodesync
%attr(-,root,root) %{_prefix}/bin/sstabledowngrade
%attr(-,root,root) %{_prefix}/bin/sstablemetadata
%attr(-,root,root) %{_prefix}/bin/sstableofflinerelevel
%attr(-,root,root) %{_prefix}/bin/sstablepartitions
%attr(-,root,root) %{_prefix}/bin/sstablerepairedset
%attr(-,root,root) %{_prefix}/bin/sstablescrub
%attr(-,root,root) %{_prefix}/bin/sstableupgrade
%attr(-,root,root) %{_prefix}/bin/sstablesplit
%attr(-,root,root) %{_prefix}/bin/sstableutil
%attr(-,root,root) %{_prefix}/bin/sstableverify
%attr(-,root,root) %{_prefix}/bin/stop-server
%attr(-,root,root) %{_prefix}/bin/token-generator
%attr(-,root,root) %{_prefix}/sbin/cassandra
%attr(-,root,root) %{_sysconfdir}/security/limits.d/cassandra.conf

%config(noreplace) %{_sysconfdir}/%{dsename}/cassandra
%config(noreplace) %{_sysconfdir}/security/limits.d/cassandra.conf
%{_datadir}/dse*
%{_datadir}/cassandra*
%config(noreplace) %{_localstatedir}/lib/cassandra*
%{_localstatedir}/log/cassandra*
