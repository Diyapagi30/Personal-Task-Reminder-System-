/*
 * task_reminder_with_mute.c
 * Medium version (~500 lines) - Final demo-ready program
 * strsep() replaced with strtok() for portability (Windows MinGW)
 *
 * Compile:
 * gcc task_reminder_with_mute.c -o task_reminder_with_mute -pthread -D_XOPEN_SOURCE=700
 *
 * Run demo:
 * ./task_reminder_with_mute --demo
 *
 */

#define _XOPEN_SOURCE 700
#define _POSIX_C_SOURCE 200809L

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <pthread.h>
#include <unistd.h>
#include <signal.h>
#include <errno.h>
#include <stdarg.h>
#include <stdatomic.h>

/* Config */
#define STORAGE_FILE "tasks.csv"
#define TEMP_STORAGE_FILE "tasks.tmp"
#define LOG_FILE "task_reminder.log"
#define LINE_BUF 1024
#define MAX_TAGS 8
#define MAX_TITLE 128
#define MAX_DESC 512
#define MAX_TAG_LEN 31

/* Logger queue */
#define LOG_QUEUE_SIZE 256
#define LOG_MSG_MAX 512

/* ANSI colors */
#define COL_RESET "\033[0m"
#define COL_RED "\033[31m"
#define COL_YELLOW "\033[33m"
#define COL_GREEN "\033[32m"
#define COL_CYAN "\033[36m"

/* Task structure */
typedef struct Task {
    int id;
    char title[MAX_TITLE];
    char desc[MAX_DESC];
    time_t due; /* epoch seconds */
    int priority; /* 0 low,1 med,2 high */
    char tags[MAX_TAGS][MAX_TAG_LEN+1];
    int tag_count;
    int done; /* 0/1 */
    int notified; /* due-time notified */
    int pre_notified; /* pre-reminder notified */
    int pre_remind_seconds; /* seconds before due for pre-reminder */
    int muted; /* 0 not muted, 1 muted */
    struct Task *next;
} Task;

/* Globals */
static Task *task_head = NULL;
static pthread_mutex_t task_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t scheduler_cond = PTHREAD_COND_INITIALIZER;
static atomic_int sigalrm_flag = 0; /* for demo signals */

/* Logger globals (producer-consumer) */
static char *log_queue[LOG_QUEUE_SIZE];
static int log_q_head = 0;
static int log_q_tail = 0;
static int log_q_count = 0;
static pthread_mutex_t log_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t log_cond = PTHREAD_COND_INITIALIZER;
static int logger_running = 1;

/* Global reminders toggle */
static atomic_int reminders_enabled = 1; /* 1 = enabled */

/* Forward declarations */
void load_tasks_from_file(void);
void save_tasks_to_file_locked(void); /* caller must hold task_mutex */
void save_tasks_to_file(void);
void log_enqueue(const char *fmt, ...);
void *logger_thread_func(void *arg);
void *scheduler_thread_func(void *arg);
void install_sigalrm_handler(void);
void sigalrm_handler(int signo);

/* Utility functions */
static void trim_nl(char *s) {
    if (!s) return;
    char *p = s + strlen(s);
    while (p > s && (*(p-1) == '\n' || *(p-1) == '\r')) *(--p) = '\0';
}

const char* prio_text(int p) {
    if (p==2) return "HIGH";
    if (p==1) return "MED";
    return "LOW";
}
const char* prio_color(int p) {
    if (p==2) return COL_RED;
    if (p==1) return COL_YELLOW;
    return COL_GREEN;
}

/* Logging: enqueue formatted message */
void log_enqueue(const char *fmt, ...) {
    char buf[LOG_MSG_MAX];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(buf, sizeof(buf), fmt, ap);
    va_end(ap);
    char *copy = strdup(buf);
    if (!copy) return;

    pthread_mutex_lock(&log_mutex);
    if (log_q_count < LOG_QUEUE_SIZE) {
        log_queue[log_q_tail] = copy;
        log_q_tail = (log_q_tail + 1) % LOG_QUEUE_SIZE;
        log_q_count++;
        pthread_cond_signal(&log_cond);
    } else {
        free(log_queue[log_q_head]);
        log_queue[log_q_head] = copy;
        log_q_head = (log_q_head + 1) % LOG_QUEUE_SIZE;
        log_q_tail = (log_q_head + log_q_count) % LOG_QUEUE_SIZE;
        pthread_cond_signal(&log_cond);
    }
    pthread_mutex_unlock(&log_mutex);
}

void *logger_thread_func(void *arg) {
    (void)arg;
    FILE *f = fopen(LOG_FILE, "a");
    if (!f) {
        perror("logger fopen");
        return NULL;
    }
    while (1) {
        pthread_mutex_lock(&log_mutex);
        while (log_q_count == 0 && logger_running)
            pthread_cond_wait(&log_cond, &log_mutex);
        if (!logger_running && log_q_count == 0) {
            pthread_mutex_unlock(&log_mutex);
            break;
        }
        char *msg = NULL;
        if (log_q_count > 0) {
            msg = log_queue[log_q_head];
            log_queue[log_q_head] = NULL;
            log_q_head = (log_q_head + 1) % LOG_QUEUE_SIZE;
            log_q_count--;
        }
        pthread_mutex_unlock(&log_mutex);
        if (msg) {
            time_t t = time(NULL);
            char timestr[64]; struct tm tm = *localtime(&t);
            strftime(timestr, sizeof(timestr), "%Y-%m-%d %H:%M:%S", &tm);
            fprintf(f, "[%s] %s\n", timestr, msg);
            fflush(f);
            free(msg);
        }
    }
    fclose(f);
    return NULL;
}

void save_tasks_to_file_locked(void) {
    FILE *f = fopen(TEMP_STORAGE_FILE, "w");
    if (!f) {
        perror("fopen temp");
        return;
    }
    for (Task *t = task_head; t; t = t->next) {
        char tagsbuf[512] = "";
        for (int i=0;i<t->tag_count;i++) {
            if (i) strncat(tagsbuf, "|", sizeof(tagsbuf)-strlen(tagsbuf)-1);
            strncat(tagsbuf, t->tags[i], sizeof(tagsbuf)-strlen(tagsbuf)-1);
        }
        fprintf(f, "%d,%s,%s,%ld,%d,%d,%d,%d,%d,%d,%s\n",
                t->id, t->title, t->desc, (long)t->due, t->priority,
                t->done, t->notified, t->pre_notified, t->pre_remind_seconds, t->muted, tagsbuf);
    }
    fflush(f); fsync(fileno(f));
    fclose(f);
    if (rename(TEMP_STORAGE_FILE, STORAGE_FILE) != 0) perror("rename");
}

void save_tasks_to_file(void) {
    pthread_mutex_lock(&task_mutex);
    save_tasks_to_file_locked();
    pthread_mutex_unlock(&task_mutex);
}

void load_tasks_from_file(void) {
    pthread_mutex_lock(&task_mutex);
    FILE *f = fopen(STORAGE_FILE, "r");
    if (!f) { pthread_mutex_unlock(&task_mutex); return; }
    char line[LINE_BUF];
    while (fgets(line, sizeof(line), f)) {
        trim_nl(line);
        if (strlen(line)==0) continue;
        char *copy = strdup(line);
        if (!copy) continue;
        char *fields[12] = {0}; int fi=0;
        char *p = copy;
        while (fi < 12) {
            char *comma = strchr(p, ',');
            if (!comma) { fields[fi++] = p; break; }
            *comma = '\0'; fields[fi++] = p; p = comma + 1;
        }
        if (fi < 10) { free(copy); continue; }
        Task *t = calloc(1, sizeof(Task));
        t->id = atoi(fields[0]);
        snprintf(t->title, sizeof(t->title), "%s", fields[1] ? fields[1] : "");
        snprintf(t->desc, sizeof(t->desc), "%s", fields[2] ? fields[2] : "");
        t->due = (time_t)atol(fields[3]);
        t->priority = atoi(fields[4]);
        t->done = atoi(fields[5]);
        t->notified = atoi(fields[6]);
        t->pre_notified = atoi(fields[7]);
        t->pre_remind_seconds = atoi(fields[8]);

        t->muted = 0;
        if (fi >= 11) {
            t->muted = atoi(fields[9]);
            if (fields[10] && strlen(fields[10])>0) {
                char *tags = fields[10];
                char *tok = strtok(tags, "|");
                int ti = 0;
                while (tok != NULL && ti < MAX_TAGS) {
                    snprintf(t->tags[ti++], sizeof(t->tags[0]), "%s", tok ? tok : "");
                    tok = strtok(NULL, "|");
                }
                t->tag_count = ti;
            }
        } else {
            /* older format: tags in fields[9] */
            if (fi >= 10 && fields[9] && strlen(fields[9])>0) {
                char *tags = fields[9];
                char *tok = strtok(tags, "|");
                int ti = 0;
                while (tok != NULL && ti < MAX_TAGS) {
                        snprintf(t->tags[ti++], sizeof(t->tags[0]), "%s", tok ? tok : "");
                        tok = strtok(NULL, "|");
                    }
                t->tag_count = ti;
            }
        }
        t->next = task_head;
        task_head = t;
        free(copy);
    }
    fclose(f);
    pthread_mutex_unlock(&task_mutex);
}

int next_task_id_locked(void) {
    int max=0;
    for (Task *t=task_head;t;t=t->next) if (t->id>max) max=t->id;
    return max+1;
}

void print_task_line(Task *t) {
    char duebuf[32]="none";
    if (t->due) {
        struct tm tm = *localtime(&t->due);
        strftime(duebuf,sizeof(duebuf),"%Y-%m-%d %H:%M", &tm);
    }
    char tagsbuf[256]="";
    for (int i=0;i<t->tag_count;i++){
        if(i) strncat(tagsbuf,"|",sizeof(tagsbuf)-strlen(tagsbuf)-1);
        strncat(tagsbuf,t->tags[i],sizeof(tagsbuf)-strlen(tagsbuf)-1);
    }
    printf("%2d | %-16s | %s%-4s%s | %d | %-12s | %s (pre:%d s) %s\n",
        t->id, duebuf, prio_color(t->priority), prio_text(t->priority), COL_RESET,
        t->done, tagsbuf, t->title, t->pre_remind_seconds, t->muted ? "[MUTED]" : "");
}

void list_tasks_ui(void) {
    pthread_mutex_lock(&task_mutex);
    if (!task_head) {
        printf("No tasks.\n");
        pthread_mutex_unlock(&task_mutex);
        return;
    }
    printf("ID | Due | Prio | Done | Tags | Title (pre-s)\n");
    printf("-------------------------------------------------------------------\n");
    time_t now=time(NULL);
    for (Task *t=task_head;t;t=t->next) {
        print_task_line(t);
        if (t->due && !t->done && t->due<now)
            printf(" -> \033[31mOVERDUE\033[0m\n");
    }
    pthread_mutex_unlock(&task_mutex);
}

void add_task_ui(void) {
    char buf[LINE_BUF];
    Task *t = calloc(1,sizeof(Task));
    if(!t){ perror("calloc"); return; }

    pthread_mutex_lock(&task_mutex);
    t->id = next_task_id_locked();
    pthread_mutex_unlock(&task_mutex);

    printf("Title: "); if (!fgets(buf,sizeof(buf),stdin)) { free(t); return; } trim_nl(buf); snprintf(t->title, sizeof(t->title), "%s", buf);
    printf("Description: "); if (!fgets(buf,sizeof(buf),stdin)) { free(t); return; } trim_nl(buf); snprintf(t->desc, sizeof(t->desc), "%s", buf);

    printf("Due date/time (YYYY-MM-DD HH:MM) or empty: ");
    if (!fgets(buf,sizeof(buf),stdin)) { free(t); return; } trim_nl(buf);
    if(strlen(buf)==0) t->due=0;
    else {
        struct tm tm={0};
        if (!strptime(buf,"%Y-%m-%d %H:%M",&tm)) t->due=0;
        else t->due=mktime(&tm);
    }

    printf("Priority (0 low,1 med,2 high) [1]: ");
    if (!fgets(buf,sizeof(buf),stdin)) { free(t); return; }
    int p=1; sscanf(buf,"%d",&p); t->priority=p;

    printf("Tags ('|' separated up to %d): ",MAX_TAGS);
    if (!fgets(buf,sizeof(buf),stdin)) { free(t); return; }
    trim_nl(buf);
    if(strlen(buf)>0){
        char *copy = strdup(buf);
        char *tok = strtok(copy, "|");
        int ti = 0;
        while (tok != NULL && ti < MAX_TAGS) {
            snprintf(t->tags[ti++], sizeof(t->tags[0]), "%s", tok ? tok : "");
            tok = strtok(NULL, "|");
        }
        t->tag_count = ti;
        free(copy);
    } else t->tag_count = 0;

    printf("Pre-reminder minutes (0 disable) [10]: ");
    if (!fgets(buf,sizeof(buf),stdin)) { free(t); return; }
    int mins=10; sscanf(buf,"%d",&mins); if(mins<0) mins=0; t->pre_remind_seconds=mins*60;

    t->done=0; t->notified=0; t->pre_notified=0; t->muted=0;

    pthread_mutex_lock(&task_mutex);
    t->next=task_head;
    task_head=t;
    save_tasks_to_file_locked();
    pthread_cond_signal(&scheduler_cond);
    pthread_mutex_unlock(&task_mutex);

    log_enqueue("Added task id=%d title=\"%s\"",t->id,t->title);
    printf("Task added (id=%d)\n",t->id);
}

void delete_task_ui(void) {
    char buf[LINE_BUF];
    printf("Delete id: ");
    if (!fgets(buf,sizeof(buf),stdin)) return;
    int id=atoi(buf);

    pthread_mutex_lock(&task_mutex);
    Task **pp = &task_head;
    while(*pp){
        if((*pp)->id==id){
            Task *rem=*pp;
            *pp=rem->next;
            save_tasks_to_file_locked();
            pthread_cond_signal(&scheduler_cond);
            pthread_mutex_unlock(&task_mutex);
            log_enqueue("Deleted task id=%d",id);
            printf("Deleted task %d\n",id);
            free(rem);
            return;
        }
        pp=&((*pp)->next);
    }
    pthread_mutex_unlock(&task_mutex);
    printf("Task %d not found.\n",id);
}

void mark_done_ui(void) {
    char buf[LINE_BUF];
    printf("Mark done id: ");
    if (!fgets(buf,sizeof(buf),stdin)) return;
    int id=atoi(buf);

    pthread_mutex_lock(&task_mutex);
    for(Task *t=task_head;t;t=t->next){
        if(t->id==id){
            t->done=1;
            save_tasks_to_file_locked();
            pthread_cond_signal(&scheduler_cond);
            pthread_mutex_unlock(&task_mutex);
            log_enqueue("Marked done id=%d",id);
            printf("Marked %d done.\n",id);
            return;
        }
    }
    pthread_mutex_unlock(&task_mutex);
    printf("Task %d not found.\n",id);
}

void toggle_mute_task_ui(void) {
    char buf[64];
    printf("Enter task id to mute/unmute: ");
    if (!fgets(buf,sizeof(buf),stdin)) return;
    int id=atoi(buf);

    pthread_mutex_lock(&task_mutex);
    for(Task *t=task_head;t;t=t->next){
        if(t->id==id){
            t->muted=!t->muted;
            save_tasks_to_file_locked();
            pthread_cond_signal(&scheduler_cond);
            pthread_mutex_unlock(&task_mutex);
            if(t->muted){
                printf("Task %d muted.\n",id);
                log_enqueue("Muted task %d",id);
            } else {
                printf("Task %d unmuted.\n",id);
                log_enqueue("Unmuted task %d",id);
            }
            return;
        }
    }
    pthread_mutex_unlock(&task_mutex);
    printf("Task %d not found.\n",id);
}

void toggle_global_reminders_ui(void) {
    int prev=atomic_load(&reminders_enabled);
    atomic_store(&reminders_enabled,!prev);
    if (prev) {
        printf("Global reminders DISABLED\n");
        log_enqueue("Global reminders disabled");
    } else {
        printf("Global reminders ENABLED\n");
        log_enqueue("Global reminders enabled");
    }
    pthread_cond_signal(&scheduler_cond);
}

time_t find_nearest_event_locked(void){
    time_t now=time(NULL);
    time_t best=0;
    for(Task *t=task_head;t;t=t->next){
        if(t->done) continue;
        if(t->pre_remind_seconds>0 && !t->pre_notified && t->due){
            time_t pre_time=t->due - t->pre_remind_seconds;
            if(pre_time<=now) return now;
            if(best==0 || pre_time<best) best=pre_time;
        }
        if(!t->notified && t->due){
            if(t->due<=now) return now;
            if(best==0 || t->due<best) best=t->due;
        }
    }
    return best;
}

void print_and_log_reminder_locked(Task *t,int is_pre){
    if(!atomic_load(&reminders_enabled) || t->muted) return;
    if(is_pre){
        printf("\n%s*** PRE-REMINDER: Task %d (%s) ***%s\n",
            COL_CYAN,t->id,t->title,COL_RESET);
        log_enqueue("Pre reminder id=%d title=%s",t->id,t->title);
        t->pre_notified=1;
    } else {
        printf("\n%s*** REMINDER: Task %d (%s) is due now! ***%s\n",
            COL_CYAN,t->id,t->title,COL_RESET);
        log_enqueue("Due reminder id=%d title=%s",t->id,t->title);
        t->notified=1;
    }
}

void *scheduler_thread_func(void *arg){
    (void)arg;
    pthread_mutex_lock(&task_mutex);
    while(1){
        time_t now=time(NULL);
        time_t next=find_nearest_event_locked();
        if(next==0){
            pthread_cond_wait(&scheduler_cond,&task_mutex);
            continue;
        }
        struct timespec ts;
        ts.tv_sec=next;
        ts.tv_nsec=0;
        int rc=pthread_cond_timedwait(&scheduler_cond,&task_mutex,&ts);
        if(rc==ETIMEDOUT){
            now=time(NULL);
            for(Task *t=task_head;t;t=t->next){
                if(t->done) continue;
                if(t->pre_remind_seconds>0 && !t->pre_notified && t->due){
                    time_t pre_time=t->due - t->pre_remind_seconds;
                    if(pre_time<=now){
                        print_and_log_reminder_locked(t,1);
                    }
                }
                if(!t->notified && t->due && t->due<=now){
                    print_and_log_reminder_locked(t,0);
                }
            }
            save_tasks_to_file_locked();
        }
    }
    pthread_mutex_unlock(&task_mutex);
    return NULL;
}

void demo_insert_immediate(void){
    Task *t=calloc(1,sizeof(Task));
    if(!t) return;
    pthread_mutex_lock(&task_mutex);
    t->id=next_task_id_locked();
    strncpy(t->title,"Demo Immediate Task",MAX_TITLE-1);
    strncpy(t->desc,"Inserted via --demo",MAX_DESC-1);
    t->due=time(NULL)+5;
    t->priority=2; t->tag_count=1;
    strncpy(t->tags[0],"demo",MAX_TAG_LEN-1);
    t->done=0; t->notified=0;
    t->pre_notified=0; t->pre_remind_seconds=0;
    t->muted=0;
    t->next=task_head;
    task_head=t;
    save_tasks_to_file_locked();
    pthread_cond_signal(&scheduler_cond);
    pthread_mutex_unlock(&task_mutex);

    log_enqueue("Demo task id=%d",t->id);
    printf("(demo) inserted id=%d, due in 5 seconds\n",t->id);
}

void sigalrm_handler(int signo){
    (void)signo;
    atomic_store(&sigalrm_flag,1);
}

void install_sigalrm_handler(void){
    struct sigaction sa;
    sa.sa_handler=sigalrm_handler;
    sa.sa_flags=0;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGALRM,&sa,NULL);
}

void print_menu(void){
    printf("\nMenu: (a)dd (l)ist (d)elete (m)arkdone (z)mute-task (u)toggle-global (q)uit (h)help\n> ");
}

int main(int argc,char **argv){
    setbuf(stdout,NULL);
    printf("Personal Task Reminder System - With Mute & Logger\n");
    printf("Storage: %s Log: %s\n",STORAGE_FILE,LOG_FILE);

    install_sigalrm_handler();

    pthread_t logger_tid;
    if (pthread_create(&logger_tid,NULL,logger_thread_func,NULL) != 0) {
        perror("pthread_create logger");
        return 1;
    }

    load_tasks_from_file();

    if(argc>1 && strcmp(argv[1],"--demo")==0){
        demo_insert_immediate();
    }

    pthread_t scheduler_tid;
    if (pthread_create(&scheduler_tid,NULL,scheduler_thread_func,NULL) != 0) {
        perror("pthread_create scheduler");
        return 1;
    }

    char buf[LINE_BUF];
    while(1){
        if(atomic_load(&sigalrm_flag)){
            printf("[Signal] SIGALRM observed.\n");
            atomic_store(&sigalrm_flag,0);
        }
        print_menu();
        if(!fgets(buf,sizeof(buf),stdin)) break;
        switch(buf[0]){
            case 'a': case 'A': add_task_ui(); break;
            case 'l': case 'L': list_tasks_ui(); break;
            case 'd': case 'D': delete_task_ui(); break;
            case 'm': case 'M': mark_done_ui(); break;
            case 'z': case 'Z': toggle_mute_task_ui(); break;
            case 'u': case 'U': toggle_global_reminders_ui(); break;
            case 'h': printf("Help: add/list/delete/mark/mute/global/quit. Use --demo for quick reminder.\n"); break;
            case 'q':
                printf("Quitting...\n");
                log_enqueue("User quit.");
                pthread_cancel(scheduler_tid);
                pthread_join(scheduler_tid,NULL);
                pthread_mutex_lock(&log_mutex);
                logger_running=0;
                pthread_cond_signal(&log_cond);
                pthread_mutex_unlock(&log_mutex);
                pthread_join(logger_tid,NULL);
                pthread_mutex_lock(&task_mutex);
                Task *c=task_head;
                while(c){Task *n=c->next; free(c); c=n;}
                pthread_mutex_unlock(&task_mutex);
                return 0;
            default:
                printf("Unknown option.\n");
        }
    }
    return 0;
}



