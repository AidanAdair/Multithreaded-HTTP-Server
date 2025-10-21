#include "asgn2_helper_funcs.h"
#include "connection.h"
//#include "debug.h"
#include "response.h"
#include "request.h"
#include "queue.h"
#include "rwlock.h"

#include <err.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include <getopt.h>
#include <pthread.h>

#include <sys/stat.h>

///////////// Linked-List Implementation /////////////////////////////////////////////////////////////////

typedef struct Node {
    char *key;
    rwlock_t *lock; // rwlock for the node
    struct Node *next;
} Node;

// Linked list structure
typedef struct {
    Node *head;
} LinkedList;

// Initialize a new linked list
LinkedList *createLinkedList(int size) {
    LinkedList *list = (LinkedList *) malloc(sizeof(LinkedList) * size);
    if (list != NULL) {
        list->head = NULL;
    }
    return list;
}

Node *searchNode(LinkedList *list, const char *key) {
    Node *current = list->head;
    while (current != NULL) {
        if (strcmp(current->key, key) == 0) {
            return current;
        }
        current = current->next;
    }
    return NULL; // Key not found
}

void insertNode(LinkedList *list, const char *key) {
    Node *existingNode = searchNode(list, key);
    if (existingNode != NULL) {
        printf("Node with key '%s' already exists\n", key);
    } else {
        // Node with the key doesn't exist, proceed to insert
        Node *newNode = (Node *) malloc(sizeof(Node));
        if (newNode != NULL) {
            newNode->key = strdup(key);
            newNode->lock = rwlock_new(N_WAY, 1);
            newNode->next = list->head;
            list->head = newNode;
        }
    }
}

// Search for a node with the given key in the linked list
void destroyLinkedList(LinkedList *list) {
    Node *current = list->head;
    while (current != NULL) {
        Node *next = current->next;
        free(current->key);
        rwlock_delete(&(current->lock));
        free(current);
        current = next;
    }
    free(list);
}

//////////////////////////////////////////////////////////////////////////////

typedef struct ThreadObj {
    pthread_t t;
    int thread_id;
} ThreadObj;

typedef ThreadObj *Thread;

queue_t *queue;

LinkedList *list;

void handle_connection(int);

void handle_get(conn_t *);
void handle_put(conn_t *);
void handle_unsupported(conn_t *);
void worker_thread(void);

#define OPTIONS "t:"

int main(int argc, char **argv) {

    int opt = 0, thread_count = 4;

    if (argc < 2) {
        warnx("wrong arguments: %s port_num", argv[0]);
        fprintf(stderr, "usage: %s <port>\n", argv[0]);
        return EXIT_FAILURE;
    }

    // parse command line and grab the correct amount of threads
    while ((opt = getopt(argc, argv, OPTIONS)) != -1) {
        switch (opt) {
        case 't': thread_count = atoi(optarg); break;
        default:
            //fprintf();
            //fprintf(stderr, "not a valid option\n");
            return EXIT_FAILURE; // Exit on invalid option
        }
    }

    char *endptr = NULL;
    size_t port = (size_t) strtoull(argv[optind], &endptr, 10);

    if (endptr && *endptr != '\0') {
        warnx("invalid port number: %s", argv[optind]);
        return EXIT_FAILURE;
    }

    // printf("thread_count: %d\n", thread_count);
    // printf("port: %zu\n", port);

    signal(SIGPIPE, SIG_IGN);

    Listener_Socket sock;

    int listen = listener_init(&sock, port);
    if (listen != 0) {
        exit(1);
    }

    // we have port number and thread_count
    // populate the thread pool using helper
    // create new queue to store up to thread_count requests
    queue = queue_new(thread_count);

    list = createLinkedList(thread_count);

    //create array of thread *objs
    // Thread thread;
    // thread->t[thread_count];

    // creating thread_count worker threads

    //  for(int i = 0; i < thread_count; i++){
    //      threads[i] = malloc(sizeof(ThreadObj));
    //      pthread_create(&thread->t[i], NULL, worker_thread,NULL);
    //  }

    pthread_t Thread[thread_count];

    for (int i = 0; i < thread_count; i++) {
        pthread_create(&Thread[i], NULL, (void *(*) (void *) ) worker_thread, NULL);
    }

    //dispatcher thread:
    //accepts connections
    //push request into a "threadsafe" queue
    while (1) {
        uintptr_t connfd = listener_accept(&sock);
        queue_push(queue, (void *) connfd);
    }
    return EXIT_SUCCESS;
}

void worker_thread() {
    while (1) {

        uintptr_t connfd = 0;
        //get connfd from queue
        queue_pop(queue, (void **) &connfd);

        //handle connection
        handle_connection(connfd);

        //close connection
        close(connfd);
    }
}

void handle_connection(int connfd) {

    conn_t *conn = conn_new(connfd);

    const Response_t *res = conn_parse(conn);

    if (res != NULL) {
        conn_send_response(conn, res);
    } else {
        //debug("%s", conn_str(conn));
        const Request_t *req = conn_get_request(conn);
        if (req == &REQUEST_GET) {
            handle_get(conn);
        } else if (req == &REQUEST_PUT) {
            handle_put(conn);
        } else {
            handle_unsupported(conn);
        }
    }

    conn_delete(&conn);
}

void audit_log(conn_t *conn, char *op, char *uri, int code) {
    if (conn_get_header(conn, "Request-Id") == NULL) {
        fprintf(stderr, "%s,/%s,%d,0\n", op, uri, code);
    } else {
        fprintf(stderr, "%s,/%s,%d,%s\n", op, uri, code, conn_get_header(conn, "Request-Id"));
    }
}

void handle_get(conn_t *conn) {

    int sent = 0;
    char *uri = conn_get_uri(conn);

    char *op = { "GET" };

    Node *n = searchNode(list, uri);

    //checks if lock is already initialized
    //then lock the code BEFORE opening file

    pthread_mutex_t mutex;
    pthread_mutex_init(&mutex, NULL);

    if (n == NULL) {
        pthread_mutex_lock(&mutex);
        insertNode(list, uri);
        n = searchNode(list, uri);
        reader_lock(n->lock);
        pthread_mutex_unlock(&mutex);
    } else {
        reader_lock(n->lock);
    }

    int fd = open(uri, O_RDONLY);

    if (fd < 0) {
        if (errno == EACCES && sent == 0) {
            conn_send_response(conn, &RESPONSE_FORBIDDEN);
            audit_log(conn, op, uri, 403);
            sent++;
        } else if (errno == ENOENT && sent == 0) {
            conn_send_response(conn, &RESPONSE_NOT_FOUND);
            audit_log(conn, op, uri, 404);
            sent++;
        } else {
            if (sent == 0) {
                conn_send_response(conn, &RESPONSE_INTERNAL_SERVER_ERROR);
                audit_log(conn, op, uri, 500);
                sent++;
            }
        }
        reader_unlock(n->lock);
        pthread_mutex_destroy(&mutex);
        close(fd);
        return;
    }


    sent = 0;
    struct stat stats;

    if (fstat(fd, &stats) < 0 && sent == 0) {
        conn_send_response(conn, &RESPONSE_INTERNAL_SERVER_ERROR);
        sent++;
    }

    off_t size = stats.st_size;
    

    if (S_ISDIR(stats.st_mode) && sent == 0) {
        conn_send_response(conn, &RESPONSE_FORBIDDEN);
        audit_log(conn, op, uri, 403);
        sent++;
    }

    if (sent > 0) {
        reader_unlock(n->lock);
        close(fd);
        return;
    }

    if (sent == 0) {
        conn_send_file(conn, fd, size);
        audit_log(conn, op, uri, 200);
        reader_unlock(n->lock);
        close(fd);
    }
}

void handle_unsupported(conn_t *conn) {
    //debug("handling unsupported request");
    // send responses
    conn_send_response(conn, &RESPONSE_NOT_IMPLEMENTED);
    char *uri = conn_get_uri(conn);
    audit_log(conn, "GET", uri, 501);
}

void handle_put(conn_t *conn) {
    int sent = 0;
    char *uri = conn_get_uri(conn);
    const Response_t *res = NULL;
    //debug("handling put request for %s", uri);

    Node *n = searchNode(list, uri);

    pthread_mutex_t mutex;
    pthread_mutex_init(&mutex, NULL);

    //checks if lock is already initialized
    if (n == NULL) {
        pthread_mutex_lock(&mutex);
        insertNode(list, uri);
        n = searchNode(list, uri);
        writer_lock(n->lock);
        pthread_mutex_unlock(&mutex);
    } else {
        writer_lock(n->lock);
    }

    // Check if file already exists BEFORE opening it.

    bool existed = access(uri, F_OK) == 0;
    //debug("%s existed? %d", uri, existed);

    // Open the file
    int fd = open(uri, O_CREAT | O_TRUNC | O_WRONLY, 0600);
    sent = 0;

    //if error opening file handle accordingly
    if (fd < 0) {
        //debug("%s: %d", uri, errno);
        if (errno == EACCES || errno == EISDIR || errno == ENOENT) {
            if (sent == 0) {
                conn_send_response(conn, &RESPONSE_FORBIDDEN);
                audit_log(conn, "PUT", uri, 403);
                sent++;
            }

        } else {
            if (sent == 0) {
                conn_send_response(conn, &RESPONSE_INTERNAL_SERVER_ERROR);
                audit_log(conn, "PUT", uri, 500);
                sent++;
            }
        }

        //unlock close file destroy mutex and return
        pthread_mutex_destroy(&mutex);
        writer_unlock(n->lock);
        close(fd);
        return;
    }

    res = conn_recv_file(conn, fd);

    if (res == NULL && existed) {
        res = &RESPONSE_OK;
        conn_send_response(conn, res);
        audit_log(conn, "PUT", uri, 200);

    } else if (res == NULL && !existed) {
        res = &RESPONSE_CREATED;
        conn_send_response(conn, res);
        audit_log(conn, "PUT", uri, 201);
    } else {
        res = &RESPONSE_INTERNAL_SERVER_ERROR;
        conn_send_response(conn, res);
        audit_log(conn, "PUT", uri, 500);
    }

    pthread_mutex_destroy(&mutex);
    writer_unlock(n->lock);
    close(fd);
}
