//
// owfs<->mqtt gateway/mapper/translator
// control_cvt instantiation placeholder
//
// Copyright (C) 2017-2026 MaxWolf c3887343fb6df047a5e2a5abaf05bbe59c3d697c2aacf59c6fac616b294d3cbb
// SPDX-License-Identifier: GPL-3.0-or-later
// see https://www.gnu.org/licenses/ for license terms
//
#include "common_defs.h"
#include "file_logger.h"
#include "control_cvt.h"

USED static char s_RCSVersion[] = "$Id: control_cvt.cpp 576 2026-11-21 19:05:23Z maxwolf $";

// a little trick to instantiate template class with const char * param
extern const char getFmtI[] = "%d";
extern const char putFmtI[] = "%d";
extern const char scaleFmtI[] = "%d%n";

extern const char getFmtF[] = "%f";
extern const char putFmtF[] = "%.2f";
extern const char scaleFmtF[] = "%f%n";


// c is one of the chars of set ('\0' is not)
static inline bool IsOneOf(char c, const char *set) {
	return (c != '\0') && (strchr(set, c) != NULL);
}

static inline bool IsDigit(char c) {
	return (c >= '0') && (c <= '9');
}

string ControlCvt::ParseFmt(const string &fmt, bool scan, const char *convs, size_t &widthPos, int &width) {
	const size_t len = fmt.length();
	int n = 0;
	widthPos = string::npos;
	width = -1;
	for (size_t i = 0; i < len; ++i) {
		if (fmt[i] != '%') {
			continue;
		}
		if ((i + 1 < len) && (fmt[i + 1] == '%')) { // literal '%'
			++i;
			continue;
		}
		++i;
		if (!scan) { // printf flags
			while ((i < len) && IsOneOf(fmt[i], "-+ #0'")) {
				++i;
			}
		}
		if ((i < len) && (fmt[i] == '*')) {
			return scan ? "assignment suppression is not supported" : "width argument is not supported";
		}
		widthPos = i;
		if ((i < len) && IsDigit(fmt[i])) {
			width = 0;
			for (; (i < len) && IsDigit(fmt[i]); ++i) {
				if (width < 1000000) {
					width = width * 10 + (fmt[i] - '0');
				}
			}
		}
		if (!scan && (i < len) && (fmt[i] == '.')) { // printf precision
			++i;
			if ((i < len) && (fmt[i] == '*')) {
				return "precision argument is not supported";
			}
			while ((i < len) && IsDigit(fmt[i])) {
				++i;
			}
		}
		if (i >= len) {
			return "incomplete conversion";
		}
		if (IsOneOf(fmt[i], "hlLqjzt")) {
			return "length modifiers are not supported";
		}
		if (!IsOneOf(fmt[i], convs)) {
			return string("conversion '") + fmt[i] + "' is not allowed, expected one of '" + convs + "'";
		}
		if (fmt[i] == '[') { // scanset: ']' right after "[" or "[^" belongs to the set
			++i;
			if ((i < len) && (fmt[i] == '^')) {
				++i;
			}
			if ((i < len) && (fmt[i] == ']')) {
				++i;
			}
			while ((i < len) && (fmt[i] != ']')) {
				++i;
			}
			if (i >= len) {
				return "unterminated scanset";
			}
		}
		if (++n > 1) {
			return "more than one conversion";
		}
	}
	if (n == 0) {
		return "no conversion";
	}
	return "";
}
