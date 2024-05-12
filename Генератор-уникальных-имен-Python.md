```{.python}
name_of_user = "Akshay Singh"
# Определите ограничения,
# такие как минимальная длина имени пользователя,
# минимальное количество специальных символов, минимальное количество цифр и т.д.
minimum_capital_letter = 1
minimum_specia_char = 1
minimum_digits = 2
min_len_of_username = 8
special_chars = ['@','#','$','&']

# Определите переменную для хранения имени пользователя,
# удалите пробел из имени пользователя и преобразуйте его в нижний регистр.
# переменная для хранения сгенерированного имени пользователя
username = ""
# удалите пробел из имени пользователя
name_of_user = "".join(name_of_user.split())
# преобразовать полное имя в нижний регистр
name_of_user = name_of_user.lower()
# вычислите минимальное количество символов, которые нам нужно взять из имени пользователя
minimum_char_from_name = min_len_of_username-minimum_digits-minimum_specia_char
# возьмите требуемую часть из названия
temp = 0
for i in range(random.randint(minimum_char_from_name,len(name_of_user))):
    if temp < minimum_capital_letter:
        username += name_of_user[i].upper()
        temp += 1
    else:
        username += name_of_user[i]
# Последний шаг - взять случайные цифры и специальные символы из списка,
# а затем перетасовать их с помощью random.shuffle() и затем вставить их последними в username.
# temp_list для хранения цифр и специальных символов,
# чтобы их можно было перетасовать перед добавлением в username
temp_list = []
# добавьте необходимые цифры
for i in range(minimum_digits):
    temp_list.append(str(random.randint(0,9)))
# добавление специальных символов
for i in range(minimum_specia_char):
    temp_list.append(special_chars[random.randint(0,len(special_chars)-1)])
# перетасовать список
random.shuffle(temp_list)
username += "".join(temp_list)
print(username)
```
[Статья](https://www.geeksforgeeks.org/how-to-generate-a-unique-username-using-python/)