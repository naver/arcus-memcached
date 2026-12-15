#!/usr/bin/perl

use strict;
#use Test::More tests => 1;
use Test::More skip_all => "binary protocol is not supported";
use FindBin qw($Bin);
use lib "$Bin/lib";
use MemcachedTest;

my $engine = shift;
my $server = get_memcached($engine, '-B binary');
my $sock = $server->sock;

$SIG{ALRM} = sub { die "alarm\n" };
alarm(2);
print $sock "Here's a bunch of garbage that doesn't look like the bin prot.";
my $rv = <$sock>;
alarm(0);
ok(1, "Either the above worked and quit, or hung forever.");

# after test
release_memcached($engine, $server);
