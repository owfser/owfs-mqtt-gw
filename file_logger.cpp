//
// owfs<->mqtt gateway/mapper/translator
// simple file logger module
//
// Copyright (C) 2017-2026 MaxWolf c3887343fb6df047a5e2a5abaf05bbe59c3d697c2aacf59c6fac616b294d3cbb
// SPDX-License-Identifier: GPL-3.0-or-later
// see https://www.gnu.org/licenses/ for license terms
//
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <ctype.h>
#include <stdarg.h>
#include <errno.h>
#include <syslog.h>
#include <time.h>
#include <sys/time.h>
#include <pthread.h>

#ifdef _MSC_VER
// unified proxy macro to pass actual buffer site 
#define SNPRLEN(n) ((sizeof(n)) - 1)
#define snprintf _snprintf
#else
#define SNPRLEN(n) ((sizeof(n)))
#endif


#ifdef syslog
# undef syslog
#endif
#ifdef openlog
# undef openlog
#endif
#ifdef setlogmask
# undef setlogmask
#endif
#ifdef closelog
# undef closelog
#endif


/* reminder...

LOG_EMERG (0)
    system is unusable 
LOG_ALERT (1)
    action must be taken immediately 
LOG_CRIT  (2)
    critical conditions 
LOG_ERR   (3)
    error conditions 
LOG_WARNING (4)
    warning conditions 
LOG_NOTICE  (5)
    normal, but significant, condition 
LOG_INFO    (6)
    informational message 
LOG_DEBUG   (7)
    debug-level message 

LOG_MASK(p) - bit of priority
LOG_UPTO(p) - all bits up and including given
*/

__attribute__ ((used)) static char s_RCSVersion[] = "$Id: file_logger.cpp 576 2026-11-21 19:05:23Z maxwolf $";

#ifndef MAX_PATH
#define MAX_PATH FILENAME_MAX
#endif

static char LogFileName[MAX_PATH] = "";
static FILE *Fout = NULL;
static volatile int Logmask = -1;
static bool Inited = false;
static bool SysRegistered = false;
// Every access to Fout goes under this lock: threads log concurrently, a log line is written
// by several stdio calls and the file can be reopened. The lock has no destructor,
// so it can be used by atexit handlers as well.
static pthread_mutex_t LogLock = PTHREAD_MUTEX_INITIALIZER;

void app_setlogfile(const char *filename) {
	strncpy(LogFileName, filename, sizeof(LogFileName) - 1);
}

void finishFileLogging() {
	pthread_mutex_lock(&LogLock);
	if (Fout && (Fout != stderr)) {
		fclose(Fout);
		Fout = stderr;
	}
	pthread_mutex_unlock(&LogLock);
}

//
// Open the log file, LogLock has to be held
// returns -1 (and logging goes to stderr) if the file can not be opened
//
static int setupFileLogging() {
	int rc = 1;
	Fout = fopen(LogFileName, "a");
	if (Fout == NULL) {
		fprintf(stderr, "Unable to open log file [%s] (%d): %s\n", LogFileName, errno, strerror(errno));
		Fout = stderr;
		rc = -1;
	}
	if (!SysRegistered) {
		atexit(finishFileLogging);
		SysRegistered = true;
	}
	Inited = true;
	return rc;
}

int app_openlog(const char *ident, int option, int facility) {
	int rc = 1;
	if (LogFileName[0] == 0) {
		openlog(ident, option, facility);
	} else {
		pthread_mutex_lock(&LogLock);
		if (!Inited) {
			rc = setupFileLogging();
		} else if (Fout == stderr) {
			rc = -1;
		}
		pthread_mutex_unlock(&LogLock);
	}
	return rc;
}

//
// Reopen the log file (after it has been rotated)
// returns 0 if logging goes to syslog, -1 if the file can not be opened (logging goes to stderr then)
//
int app_reopenlog(void) {
	int rc;
	if (LogFileName[0] == 0) {
		return 0;
	}
	pthread_mutex_lock(&LogLock);
	if (Fout && (Fout != stderr)) {
		fclose(Fout);
	}
	rc = setupFileLogging();
	pthread_mutex_unlock(&LogLock);
	return rc;
}

int app_setlogmask(int mask) {
	if (LogFileName[0] == 0) {
		return setlogmask(mask);
	} else {
		int retval = Logmask;
		Logmask = mask;
		return retval;
	}
}

int _setlogmask_str(const char *val) {
  int mask = -1;
	if (isdigit(*val)) {
		mask = (int)strtol(val, NULL, 0);
	} else {
		if (strcmp(val, "EMERG") == 0) mask = LOG_UPTO(LOG_EMERG);
		else if (strcmp(val, "ALERT") == 0) mask = LOG_UPTO(LOG_ALERT);
		else if (strcmp(val, "CRIT") == 0) mask = LOG_UPTO(LOG_CRIT);
		else if (strcmp(val, "ERR") == 0) mask = LOG_UPTO(LOG_ERR);
		else if (strcmp(val, "WARNING") == 0) mask = LOG_UPTO(LOG_WARNING);
		else if (strcmp(val, "NOTICE") == 0) mask = LOG_UPTO(LOG_NOTICE);
		else if (strcmp(val, "INFO") == 0) mask = LOG_UPTO(LOG_INFO);
		else if (strcmp(val, "DEBUG") == 0) mask = LOG_UPTO(LOG_DEBUG);
		else return -1; // unknown level name: the mask is kept
	}
	app_setlogmask(mask);
	return mask;
}

void app_log(int level, const char *fmt, ...) {
  va_list p;
  char tbuf[64];
  	if (LogFileName[0] == 0) {
  		va_start(p, fmt);
  		vsyslog(level, fmt, p);
  		va_end(p);
  		return;
  	}
	if (!(LOG_MASK(level) & Logmask)) {
		return;
	}
	struct timeval tv;
	struct tm lt;
	gettimeofday(&tv, NULL);
	localtime_r(&tv.tv_sec, &lt); // localtime() result is shared between threads
	snprintf(tbuf, SNPRLEN(tbuf), "%04d-%02d-%02dT%02d:%02d:%02d.%03d ",
			lt.tm_year + 1900,
			lt.tm_mon + 1,
			lt.tm_mday,
			lt.tm_hour,
			lt.tm_min,
			lt.tm_sec,
			(int)(tv.tv_usec/1000));

	pthread_mutex_lock(&LogLock); // keeps the line in one piece and Fout valid
	if (!Inited) {
		setupFileLogging();
	}
    va_start(p, fmt);
#ifndef TEST_BUILD
    fprintf(Fout, "%s", tbuf);
#endif
    vfprintf(Fout, fmt, p);
	fprintf(Fout, "\n");
	fflush(Fout);
    va_end(p);
    if ((level <= LOG_ERR) && (Fout != stderr)) {
        va_start(p, fmt);
        fprintf(stderr, "%s", tbuf);
        vfprintf(stderr, fmt, p);
    	fprintf(stderr, "\n");
   		fflush(stderr);
        va_end(p);
    }
	pthread_mutex_unlock(&LogLock);
}


void app_closelog(void) {
	if (LogFileName[0] == 0) {
		closelog();
	} else {
		finishFileLogging();
	}
}

// SIGHUP is not handled here: fclose()/fopen() are not allowed in a signal handler and would race
// with logging threads; the application calls app_reopenlog() when it gets SIGHUP synchronously

