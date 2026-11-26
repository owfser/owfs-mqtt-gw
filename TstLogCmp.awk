#
BEGIN {
	FName1 = ARGV[1];
	FName2 = ARGV[2];
	finish = 0;
	lineN = 0;
	do {
		++lineN
		e1 = (getline < FName1);
   		if (e1 < 0) {
   			print "File " FName1 " read error at line " lineN ": " ERRNO > "/dev/stderr"
   			exit(1);
   		}
		s1 = $0
		e2 = (getline < FName2);
   		if (e2 < 0) {
   			print "File " FName1 " read error at line " lineN ": " ERRNO > "/dev/stderr"
   			exit(1);
   		}
		s2 = $0
		if ((e1 == 0) && (e2 == 0)) {
			finish = 1;
		} else {
			gsub(/\{(.*)\}/, "{}", s1);
			gsub(/\[[0-9]+-[0-9]+-[0-9]+T[0-9]+:[0-9]+:[0-9]+\.[0-9]+ [0-9]+\]/, "{}", s1);
			gsub(/\{(.*)\}/, "{}", s2);
			gsub(/\[[0-9]+-[0-9]+-[0-9]+T[0-9]+:[0-9]+:[0-9]+\.[0-9]+ [0-9]+\]/, "{}", s2);
			if (s1 != s2) {
				print "File " FName1 " differs from " FName2 " at line " lineN  > "/dev/stderr"
				print "[" s1 "]!=[" s2 "]" > "/dev/stderr"
				exit(1);
			}
		}
	} while(!finish);
	print "Files " FName1 " and " FName2 " are equivalent"  > "/dev/stderr"
	exit(0);
}
