from collections import Counter

def count_words(file_path):
    with open(file_path, 'r') as file:
        words = file.read().split()
        return Counter(words)

def main():
    files = ['0.txt', '1.txt']
    total_counter = Counter()

    for file in files:
        total_counter.update(count_words(file))

    word_count_list = list(total_counter.items())
    print(word_count_list)

if __name__ == "__main__":
    main()