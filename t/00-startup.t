#!/usr/bin/perl

use strict;
use Test::More tests => 9;
use FindBin qw($Bin);
use lib "$Bin/lib";
use MemcachedTest;

my $engine = shift;
my $server;
my $stats;
eval {
    $server = get_memcached($engine);
    ok($server, "started the server");
};
is($@, '', 'Basic startup works');

eval {
    $server = get_memcached($engine, "-l fooble");
};
ok($@, "Died with illegal -l args");

eval {
    $server = get_memcached($engine, "-l 127.0.0.1");
};
is($@,'', "-l 127.0.0.1 works");

eval {
    $server = get_memcached($engine, '-C');
    $stats = mem_stats($server->sock, 'settings');
    is('no', $stats->{'cas_enabled'});
};
is($@, '', "-C works");

eval {
    $server = get_memcached($engine, '-b 8675');
    $stats = mem_stats($server->sock, 'settings');
    is('8675', $stats->{'tcp_backlog'});
};
is($@, '', "-b works");

# Should not allow -t 0
eval {
    $server = get_memcached($engine, "-t 0");
};
ok($@, "Died with illegal 0 thread count");

# after test
release_memcached($engine, $server);
