#ifndef SR4P_POST_H
#define SR4P_POST_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct Sr3Poster Sr3Poster;

enum sr4p_poster_operation {
    SR3_POST_ANNOUNCE = 0,
    SR3_POST_REMOVE_FILE = 1,
    SR3_POST_REMOVE_DIRECTORY = 2
};

enum sr4p_poster_status {
    SR3_POST_OK = 0,
    SR3_POST_INVALID_ARGUMENT = 1,
    SR3_POST_OPERATION_FAILED = 2,
    SR3_POST_PANIC = 3
};

uint32_t sr4p_poster_abi_version(void);

/*
 * Open a configured poster. A null config_name reads SR_POST_CONFIG.
 * On failure, returns null and writes a message to error_buffer when provided.
 */
Sr3Poster *sr4p_poster_open(
    const char *config_name,
    char *error_buffer,
    size_t error_buffer_capacity
);

/*
 * Submit one announce or removal event. Returns an sr4p_poster_status value.
 * The path is borrowed for the duration of the call.
 */
int sr4p_poster_post(
    Sr3Poster *poster,
    const char *path,
    int operation,
    char *error_buffer,
    size_t error_buffer_capacity
);

/* Submit an event without applying the poster's own interval/defer policy. */
int sr4p_poster_post_immediate(
    Sr3Poster *poster,
    const char *path,
    int operation,
    char *error_buffer,
    size_t error_buffer_capacity,
    size_t *published_messages
);

/*
 * Submit the new-path advertisement for a rename or hard link.
 * is_link is nonzero for a hard-link event.
 */
int sr4p_poster_rename(
    Sr3Poster *poster,
    const char *old_path,
    const char *new_path,
    int is_link,
    char *error_buffer,
    size_t error_buffer_capacity
);

/* Rename/link variant returning the number of accepted messages. */
int sr4p_poster_rename_report(
    Sr3Poster *poster,
    const char *old_path,
    const char *new_path,
    int is_link,
    char *error_buffer,
    size_t error_buffer_capacity,
    size_t *published_messages
);

/* Publish deferred/final interval-suppressed events. */
int sr4p_poster_flush(
    Sr3Poster *poster,
    char *error_buffer,
    size_t error_buffer_capacity
);

/* Returns 1 when the shim should skip parent-open files, 0 otherwise, -1 on error. */
int sr4p_poster_skip_parent_open_files(const Sr3Poster *poster);

/* Read shim-specific filename coalescing settings from the resolved config. */
int sr4p_poster_shim_settings(
    const Sr3Poster *poster,
    uint64_t *min_interval_nanos,
    int *defer_to_exit
);

/* Close broker connections and release the poster handle. */
void sr4p_poster_close(Sr3Poster *poster);

#ifdef __cplusplus
}
#endif

#endif /* SR4P_POST_H */
