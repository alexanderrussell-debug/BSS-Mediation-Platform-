#!/usr/bin/perl
# smsc_pull.pl - pulls SMSC files for SMSC_SG (cron: */10 * * * *)
# Written 2010 for the old Comverse mediation, still in use.
#
# Connection settings come from the environment (never from this file - SEC-2023-118):
#   SMSC_SFTP_HOST, SMSC_SFTP_USER   required
#   SMSC_SFTP_PASS                   password (SFTP: needs sshpass; omit to use the ssh key of the ums user)
#   SMSC_PROTOCOL                    sftp (default) or ftp. The SMSC has historically only offered FTP
#                                    *active* mode; set SMSC_PROTOCOL=ftp until it is moved to SFTP.
#   SMSC_REMOTE_DIR, SMSC_LOCAL_DIR  default /var/cdr/export and /opt/ums/data/input/SMSC_SG
# Files are downloaded as NAME.part, renamed when complete, then deleted on the SMSC.
use strict;

my $host   = $ENV{SMSC_SFTP_HOST} or die "SMSC_SFTP_HOST not set\n";
my $user   = $ENV{SMSC_SFTP_USER} or die "SMSC_SFTP_USER not set\n";
my $pass   = $ENV{SMSC_SFTP_PASS};
my $proto  = lc($ENV{SMSC_PROTOCOL} || "sftp");
my $remote = $ENV{SMSC_REMOTE_DIR} || "/var/cdr/export";
my $local  = $ENV{SMSC_LOCAL_DIR} || "/opt/ums/data/input/SMSC_SG";
my $pattern = qr/^SMSC_.*\.txt$/;

if ($proto eq "ftp") {
    pull_ftp();
} elsif ($proto eq "sftp") {
    pull_sftp();
} else {
    die "SMSC_PROTOCOL must be sftp or ftp\n";
}
# clean up archive older than 30 days
system("find /opt/ums/data/archive -mtime +30 -exec rm -f {} \\;");

sub pull_ftp {
    require Net::FTP;
    defined $pass or die "SMSC_SFTP_PASS not set\n";
    my $ftp = Net::FTP->new($host, Passive => 0) or die "connect: $@";
    $ftp->login($user, $pass) or die "login failed";
    $ftp->cwd($remote);
    foreach my $f ($ftp->ls("SMSC_*.txt")) {
        $ftp->get($f, "$local/$f.part") or next;
        rename("$local/$f.part", "$local/$f");
        $ftp->delete($f);
    }
    $ftp->quit;
}

sub pull_sftp {
    my @names = grep { $_ =~ $pattern } map { s{.*/}{}r } split /\n/, sftp("ls -1 $remote");
    foreach my $f (@names) {
        if (!eval { sftp("get $remote/$f $local/$f.part"); 1 }) {
            warn "get $f failed: $@";
            unlink("$local/$f.part");
            next;
        }
        rename("$local/$f.part", "$local/$f") or next;
        eval { sftp("rm $remote/$f"); 1 } or warn "remote delete of $f failed: $@";
    }
}

# runs one batch command, returns its output; dies on failure
sub sftp {
    my ($cmd) = @_;
    my @argv = ("sftp", "-q", "-b", "-", "-o", "ConnectTimeout=30");
    push @argv, "-P", $ENV{SMSC_SFTP_PORT} if $ENV{SMSC_SFTP_PORT};
    if (defined $pass && length $pass) {
        # password via the environment, never on the command line
        local $ENV{SSHPASS} = $pass;
        unshift @argv, "sshpass", "-e";
        push @argv, "-o", "BatchMode=no";
        return run(\@argv, $cmd);
    }
    push @argv, "-o", "BatchMode=yes";
    return run(\@argv, $cmd);
}

sub run {
    my ($argv, $cmd) = @_;
    my $tmp = "$local/.smsc_pull.$$";
    open(my $in, "|-", join(" ", map { quotemeta } @$argv, "$user\@$host") . " > $tmp 2>&1")
        or die "cannot run sftp: $!";
    print $in "$cmd\n";
    close($in);
    my $rc = $?;
    open(my $out, "<", $tmp);
    local $/;
    my $text = <$out> // "";
    close($out);
    unlink($tmp);
    die "sftp '$cmd' failed: $text" if $rc != 0;
    $text =~ s/^sftp> .*\n//mg;
    return $text;
}
