#include <iostream>
#include <thread>
#include <unistd.h>
#include <cstdlib>
#include <ctime>
#include <queue>
#include <string>
#include <vector>
#include <mutex>
#include <condition_variable>
#include <atomic>
#include <memory>
#include <sstream>
#include <iomanip>
#include <chrono>
#include <semaphore.h>

using namespace std;
using namespace std::chrono;

// Struktur zur Repräsentation eines Briefes
struct Letter {
    int receiverId;
    string content;
    system_clock::time_point creationTime;
    system_clock::time_point deliveryTime;
    system_clock::time_point receiptTime;
};

// Struktur zur Speicherung von Lieferinformationen
struct DeliveryInfo {
    int letterNumber;
    int supplierId;
    int receiverId;
    string content;
    double deliveryDuration; // Lieferdauer
    double receiptDuration;  // Empfangsdauer
};

// Globale Variablen
int r;  // Häufigkeit der Erstellung von Briefen
int m;  // Anzahl der Lieferanten
int n;  // Anzahl der Empfänger
int maxLetters = 3; // Maximale Kapazität für Briefe
int maxLettersToDeliver; // Maximale Anzahl von Briefen zur Lieferung
system_clock::time_point StartZeit; // Zur allgemeine Zeitmessung
system_clock::time_point EndZeit; // Zur allgemeine Zeitmessung

queue<Letter> logisticCenter;  // Logistikzentrum mit Briefen
mutex mtx;                     // Mutex zum Schutz des Zugriffs auf logisticCenter
condition_variable cv;         // Bedingungsvariable zur Benachrichtigung der Lieferanten

// Briefkästen der Empfänger
vector<queue<Letter>> mailboxes;
vector<unique_ptr<mutex>> mailboxMutexes;
vector<unique_ptr<condition_variable>> mailboxCVs;
atomic<int> deliveredLetters{0}; // Anzahl der zugestellten Briefe

vector<DeliveryInfo> deliveryLog; // Vektor zur Speicherung von Lieferprotokollen
mutex deliveryLogMutex; // Mutex zum Schutz des Zugriffs auf deliveryLog
atomic<bool> stop{false}; // end of the threads

//  Semaphore zur Synchronisation des Empfangs eines Briefes und der Bestätigung seines Erhalts.
vector<sem_t> deliveryConfirmations;

void logisticCenterThread() {
    srand(time(nullptr));  // Initialisierung des Zufallsgenerators

    while (deliveredLetters < maxLettersToDeliver) {
        usleep(rand() % (1000000 / r));  // Zufällige Verzögerung vor Erstellung des nächsten Briefes

        Letter newLetter;
        newLetter.receiverId = rand() % n;  // Zufällige Auswahl des Empfängers
        newLetter.content = "Inhalt des Briefes";  // Beispielinhalt des Briefes
        newLetter.creationTime = system_clock::now(); // Zeitpunkt der Erstellung des Briefes

        unique_lock<mutex> lock(mtx);
        if (deliveredLetters >= maxLettersToDeliver) {
            cout << endl << "Beendigung der Brieferstellung nach Erreichen des Limits logisticCenterThread" << endl;
            break; // Beendigung der Brieferstellung nach Erreichen des Limits
        }
        logisticCenter.push(newLetter);  // Platzierung des Briefes im Logistikzentrum
        cv.notify_one();
    }

    // end
    stop = true;
    cv.notify_all();
    for (auto& cv : mailboxCVs) {
        cv->notify_all();
    }

    for (int i = 0; i < n; ++i) {
        sem_post(&deliveryConfirmations[i]);
    }
}

void deliveryThread(int supplierId) {
    queue<Letter> deliveryQueue;

    while (true) {
        {
            unique_lock<mutex> lock(mtx);
            cv.wait(lock, [&]{ return !logisticCenter.empty() || stop; });  // Warten auf neue Briefe oder Beendigung der Arbeit

            if (logisticCenter.empty() && stop) {
                break; // Beendigung der Arbeit nach Erreichen des Limits
            }

            while (!logisticCenter.empty() && deliveryQueue.size() < maxLetters) {
                deliveryQueue.push(logisticCenter.front());
                logisticCenter.pop();
            }
        }

        // Zustellung der Briefe
        while (!deliveryQueue.empty()) {
            Letter letter = deliveryQueue.front();
            deliveryQueue.pop();

            // Simulation der Briefzustellung
            usleep(rand() % 1000000);
            letter.deliveryTime = system_clock::now(); // Zeitpunkt der Zustellung des Briefes

            // Platzierung des Briefes im Briefkasten des Empfängers
            {
                unique_lock<mutex> mailboxLock(*mailboxMutexes[letter.receiverId]);
                mailboxes[letter.receiverId].push(letter);
                mailboxCVs[letter.receiverId]->notify_one();
            }

            {
                unique_lock<mutex> lock(deliveryLogMutex);
                deliveryLog.push_back({deliveredLetters + 1, supplierId, letter.receiverId, letter.content,
                                       duration<double>(letter.deliveryTime - letter.creationTime).count(), 0.0});
            }

            // waiting for the confirmation
            sem_wait(&deliveryConfirmations[letter.receiverId]);

            cout << "Brief Nr." << deliveredLetters + 1 << " für Empfänger " << letter.receiverId << " zugestellt von Zusteller " << supplierId << "." << endl;

                        deliveredLetters++;
        }
    }
}

void receiverThread(int receiverId) {
    while (true) {
        unique_lock<mutex> mailboxLock(*mailboxMutexes[receiverId]);
        mailboxCVs[receiverId]->wait(mailboxLock, [&] { return !mailboxes[receiverId].empty() || stop; });

        while (!mailboxes[receiverId].empty()) {
            Letter letter = mailboxes[receiverId].front();
            mailboxes[receiverId].pop();
            letter.receiptTime = system_clock::now(); // Zeitpunkt des Erhalts des Briefes
            cout << "Empfänger " << receiverId << " hat den Brief erhalten: " << letter.content << endl;

            {
                unique_lock<mutex> lock(deliveryLogMutex);
                for (auto& entry : deliveryLog) {
                    if (entry.letterNumber == deliveredLetters + 1) {
                        entry.receiptDuration = duration<double>(letter.receiptTime - letter.deliveryTime).count();
                    }
                }
            }

            // confirmatio to Delivery
            sem_post(&deliveryConfirmations[receiverId]);
        }

        if (stop && mailboxes[receiverId].empty()) {
            break; // Beendigung der Arbeit nach Erreichen des Limits
        }
    }
}

int main() {
    // Eingabe der Daten von der Konsole
    cout << "Geben Sie die Häufigkeit der Brieferstellung ein (r): ";
            cin >> r;
    cout << "Geben Sie die Anzahl der Zusteller ein (m): ";
    cin >> m;
    cout << "Geben Sie die Anzahl der Empfänger ein (n): ";
            cin >> n;
    cout << "Geben Sie die maximale Anzahl der zu liefernden Briefe ein: ";
    cin >> maxLettersToDeliver;

    mailboxes.resize(n);
    mailboxMutexes.resize(n);
    mailboxCVs.resize(n);
    deliveryConfirmations.resize(n);

    for (int i = 0; i < n; ++i) {
        mailboxMutexes[i] = make_unique<mutex>();
        mailboxCVs[i] = make_unique<condition_variable>();
        sem_init(&deliveryConfirmations[i], 0, 0); // initial semaphore
    }

    StartZeit = system_clock::now();
    // Erstellung des Threads für das Logistikzentrum
    thread logisticCenter(logisticCenterThread);

    // Erstellung der Threads für die Zusteller
    vector<thread> deliveryThreads;
    for (int i = 0; i < m; ++i) {
        deliveryThreads.emplace_back(deliveryThread, i);
    }

    // Erstellung der Threads für die Empfänger
    vector<thread> receiverThreads;
    for (int i = 0; i < n; ++i) {
        receiverThreads.emplace_back(receiverThread, i);
    }

    // Warten auf Beendigung aller Threads
    logisticCenter.join();
    for (auto& t : deliveryThreads) {
        t.join();
    }
    for (auto& t : receiverThreads) {
        t.join();
    }
    EndZeit = system_clock::now();
    double reinZeit = duration<double>(EndZeit - StartZeit).count();

    // clean semaphore
    for (int i = 0; i < n; ++i) {
        sem_destroy(&deliveryConfirmations[i]);
    }

    // Ausgabe der Lieferprotokolle in Tabellenform
    cout << "\nLieferprotokoll:" << endl;
    cout << setw(12) << "Nr. Brief" << setw(12) << "Zusteller" << setw(12) << "Empfänger" << setw(20) << "Lieferdauer" << endl;
            cout << string(86, '-') << endl;
    double totalDeliveryDuration = 0.0;

    for (const auto& entry : deliveryLog) {
        cout << setw(12) << entry.letterNumber
             << setw(12) << entry.supplierId
             << setw(12) << entry.receiverId
             << setw(20) << entry.deliveryDuration << endl;

        totalDeliveryDuration += entry.deliveryDuration;
    }

    // Ausgabe der Gesamtzeiten
    cout << "\nZeitverbrauch insgesamt:" << endl;
    cout << "Gesamte Lieferdauer: " << totalDeliveryDuration << " Sekunden" << endl;
    cout << "Gesamte Zeit: " << reinZeit << " Sekunden" << endl;

    return 0;
}