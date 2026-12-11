# Build & Install
## 패키지 설치
```
yum install gcc make which libtool (CentOS / Redhat)
apt-get install build-essential libtool (Ubuntu)
brew install autoconf automake libtool (OSX)
```
## Source 가져오기
```
wget https://github.com/naver/arcus-memcached/releases/download/<version>/arcus-memcached-<version>.tar.gz
tar -zxvf arcus-memcached-<version>.tar.gz
cd arcus-memcached-<version>
```
또는
```
git clone https://github.com/naver/arcus-memcached.git
cd arcus-memcached
git switch -d <version>
./config/autorun.sh
```
## Compile
의존 라이브러리([libevent](https://github.com/libevent/libevent), [arcus-zookeeper](https://github.com/naver/arcus-zookeeper), [cyrus-sasl](https://github.com/cyrusimap/cyrus-sasl)) 설치
```
./deps/install.sh [<arcus_install_path>]
```
- 경로를 주지 않으면 `/usr/local`에 설치됩니다.

arcus-memcached 설치
```
./configure [--prefix=<arcus_install_path>] [--enable-zk-integration]
make
make install
```
- `--prefix`를 주지 않으면 `/usr/local`을 prefix로 사용합니다.
- 의존 라이브러리를 prefix와 다른 경로에 설치했다면 `--with-libevent`, `--with-zookeeper`, `--with-sasl` 옵션으로 그 경로를 지정합니다.

`./configure` 수행 시 다음과 같은 option을 사용할 수 있습니다. 하위 option은 상위 option과 함께 사용합니다. 전체 option은 `./configure --help`로 확인할 수 있습니다.
- `--prefix=<arcus_install_path>`: arcus-memcached가 설치될 경로 지정 (미지정 시 `/usr/local`)
- `--with-libevent=<libevent_install_path>`: libevent가 설치된 경로 지정
- `--enable-zk-integration`: ZooKeeper 기반 클러스터링 사용 (실행 시 `-z` 옵션으로 ZooKeeper ensemble 지정)
  - `--with-zookeeper=<zookeeper_install_path>`: arcus-zookeeper가 설치된 경로 지정
  - `--with-zk-reconfig`: ZooKeeper ensemble 구성 변경(dynamic reconfig) 자동 반영
- `--enable-sasl`: SASL 인증 사용 ([SASL 문서](administration/sasl.md) 참고)
  - `--with-sasl=<sasl_install_path>`: cyrus-sasl이 설치된 경로 지정

# Test
```
yum install perl-core
```
unit test
```
make test
```
특정 테스트만 수행
```
perl ./t/<test_script>.t
```
동시성 관련 문제(used port 등)로 테스트 실패하는 경우
```perl
# run_test.pl
my $opt = '--job 1'; # --job N : run N test jobs in parallel
```
