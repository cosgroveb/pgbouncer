#include "test_common.h"

#include <locale.h>

#include <usual/crypto/csrandom.h>

struct testgroup_t groups[] = {
	{ "aatree/", aatree_tests },
	{ "base/", base_tests },
	{ "bits/", bits_tests },
	{ "cbtree/", cbtree_tests },
	{ "cfparser/", cfparser_tests },
	{ "crypto/", crypto_tests },
	{ "ctype/", ctype_tests },
	{ "cxalloc/", cxalloc_tests },
	{ "endian/", endian_tests },
	{ "fileutil/", fileutil_tests },
	{ "getopt/", getopt_tests },
	{ "hashtab/", hashtab_tests },
	{ "list/", list_tests },
	{ "netdb/", netdb_tests },
	{ "pgutil/", pgutil_tests },
	{ "regex/", regex_tests },
	{ "socket/", socket_tests },
	{ "string/", string_tests },
	{ "strpool/", strpool_tests },
	{ "time/", time_tests },
	{ "tls/", tls_tests },
	END_OF_GROUPS
};

const char *tdata(const char *fn)
{
	static char buf[256];
	const char *dir = getenv("LIBUSUAL_TEST_DATA_DIR");
	snprintf(buf, sizeof buf, "%s/%s", dir ? dir : ".", fn);
	return buf;
}

int main(int argc, const char *argv[])
{
	unsigned int seed = csrandom();

	if (getenv("USE_LOCALE"))
		setlocale(LC_ALL, "");

	srand(seed);
	printf("initial seed: %u\n", seed);

	return tinytest_main(argc, argv, groups);
}
