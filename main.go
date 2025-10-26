package main

import (
	"fmt"
	"sync"
)

// fanIn объединяет несколько каналов в один
func fanIn(inputs ...<-chan int) <-chan int {
	output := make(chan int)  // Общий выходной канал
	var wg sync.WaitGroup     // Для отслеживания работающих горутин

	// Запускаем для каждого входного канала отдельную горутину
	for _, input := range inputs {
		wg.Add(1)
		go func(ch <-chan int) {
			defer wg.Done()
			// Пересылаем все данные из входного канала в выходной
			for value := range ch {
				output <- value
			}
		}(input)
	}

	// Закрываем выходной канал после завершения всех горутин
	go func() {
		wg.Wait()
		close(output)
	}()

	return output
}

func main() {
	// Создаем два исходных канала
	ch1 := make(chan int)
	ch2 := make(chan int)

	// Генератор данных для первого канала
	go func() {
		for i := 0; i < 3; i++ {
			ch1 <- i
		}
		close(ch1)
	}()

	// Генератор данных для второго канала
	go func() {
		for i := 10; i < 13; i++ {
			ch2 <- i
		}
		close(ch2)
	}()

	// Объединяем каналы
	merged := fanIn(ch1, ch2)

	// Читаем объединенные данные до закрытия канала
	for value := range merged {
		fmt.Println(value)
	}
}