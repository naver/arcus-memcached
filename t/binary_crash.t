#!/usr/bin/perl

use strict;
#use Test::More tests => 2;
use Test::More skip_all => "binary protocol is not supported";
use FindBin qw($Bin);
use lib "$Bin/lib";
use MemcachedTest;

my $engine = shift;
my $server = get_memcached($engine);
my $sock = $server->sock;

ok($server->new_sock, "opened new socket");

print $sock "\x80\x12\x00\x01\x08\x00\x00\x00\xff\xff\xff\xe8\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\xff\xff\xff\xff\x01\x00\x00\x00\x00\x00\x00\x00\x00\x000\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00";

sleep 0.5;
ok($server->new_sock, "failed to open new socket");

# after test
release_memcached($engine, $server);
