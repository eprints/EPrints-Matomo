#!/usr/bin/perl -w -I/opt/eprints3/perl_lib

# ./yesterdays_accesses [archive id]
# this will schedule in the upload of all access results from yesterday, using UTC to avoid clock changing issues 

use EPrints;

use strict;

my $repoid = shift @ARGV;

my $session = new EPrints::Session(1, $repoid, 1);
if( !defined $session )
{
  print STDERR "Failed to load repository: $repoid\n";
  exit 1;
}



my $repo   = $session;

# likely run from cron, so don't want too much cronspam
$repo->{config}->{'matomo'}->{'verbosity'} = 0;

my $plugin = $repo->plugin('Event::MatomoEvent');

my $result = $plugin->initiate_yesterdays_upload($repo);

if ( $result eq "failed" )
{
	print STDERR "Failed to create MatomoEvent task in the event queue\n";
	exit 1;
}
