/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.api.java.typeutils;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.functions.Function;
import org.apache.flink.api.common.functions.InvalidTypesException;

import java.lang.invoke.SerializedLambda;
import java.lang.reflect.Array;
import java.lang.reflect.Constructor;
import java.lang.reflect.GenericArrayType;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

import static org.apache.flink.shaded.asm9.org.objectweb.asm.Type.getConstructorDescriptor;
import static org.apache.flink.shaded.asm9.org.objectweb.asm.Type.getMethodDescriptor;

@Internal
public class TypeExtractionUtils {

    private TypeExtractionUtils() {
        // do not allow instantiation
    }

    /** Similar to a Java 8 Executable but with a return type. */
    public static class LambdaExecutable {

        private Type[] parameterTypes;
        private Type returnType;            // 方法返回类型（含泛型信息）
        private String name;                // 方法名
        private Object executable;          // 原始的Method或Constructor对象

        public LambdaExecutable(Constructor<?> constructor) {
            this.parameterTypes = constructor.getGenericParameterTypes();
            this.returnType = constructor.getDeclaringClass();
            this.name = constructor.getName();
            this.executable = constructor;
        }

        public LambdaExecutable(Method method) {
            this.parameterTypes = method.getGenericParameterTypes();
            this.returnType = method.getGenericReturnType();
            this.name = method.getName();
            this.executable = method;
        }

        public Type[] getParameterTypes() {
            return parameterTypes;
        }

        public Type getReturnType() {
            return returnType;
        }

        public String getName() {
            return name;
        }

        public boolean executablesEquals(Method m) {
            return executable.equals(m);
        }

        public boolean executablesEquals(Constructor<?> c) {
            return executable.equals(c);
        }
    }

    /**
     * 检测一个 Function 是否是 Java 8 Lambda 表达式
     * 如果是，则提取出 Lambda 实际指向的方法或构造函数，封装为 LambdaExecutable 返回
     */
    public static LambdaExecutable checkAndExtractLambda(Function function)
            throws TypeExtractionException {


        // TODO - 1 :  第1步: 尝试获取 SerializedLambda

        try {

            /**
             * // JVM为每个Lambda自动生成类似这样的代码:
             * class MyClass$$Lambda$1 implements MapFunction<String, Integer> {
             *
             *     // JVM自动生成的writeReplace方法
             *     private Object writeReplace() {
             *         return new SerializedLambda(
             *             MyClass.class,           // 捕获类（Lambda定义所在的类）
             *             "MapFunction",           // 函数式接口名
             *             "apply",                 // 函数式接口方法名
             *             "com/example/MyClass",   // 实现类名（implClass）
             *             "lambda$main$0",         // 实现方法名（implMethodName）
             *             "(Ljava/lang/String;)I"  // 实现方法签名（implMethodSignature）
             *         );
             *     }
             *
             *     @Override
             *     public Integer apply(String s) {
             *         return MyClass.lambda$main$0(s);  // 调用编译器生成的静态方法
             *     }
             * }
             *
             * // 编译器在MyClass中生成的静态方法
             * class MyClass {
             *     private static Integer lambda$main$0(String s) {
             *         return s.length();  // Lambda的实际逻辑
             *     }
             * }
             */
            SerializedLambda serializedLambda = null;

            // 从当前类开始，沿继承链向上查找
            // 为什么要遍历父类？Lambda可能被包装在子类中
            for (Class<?> clazz = function.getClass(); clazz != null; clazz = clazz.getSuperclass()) {

                try {

                    // 这是Java序列化机制的钩子方法
                    // JVM为每个Lambda自动生成这个方法，返回SerializedLambda对象
                    // 普通类没有这个方法（会抛NoSuchMethodException）
                    Method replaceMethod = clazz.getDeclaredMethod("writeReplace");
                    replaceMethod.setAccessible(true);                       // Lambda生成的writeReplace是private的，需要强制访问
                    Object serialVersion = replaceMethod.invoke(function);   // 调用writeReplace，获取序列化表示

                    if (serialVersion != null && serialVersion.getClass() == SerializedLambda.class) {
                        serializedLambda = (SerializedLambda) serialVersion;      // 确认是SerializedLambda类型，说明这是一个Lambda
                        break;
                    }
                } catch (NoSuchMethodException e) {
                    // thrown if the method is not there. fall through the loop
                }
            }

            // not a lambda method -> return null
            if (serializedLambda == null) {
                // 整个继承链都没找到SerializedLambda
                // 说明这是普通匿名类或具名类，不是Lambda
                // 返回null，调用者会用其他方式提取类型
                return null;
            }

            // TODO-2 :  从SerializedLambda提取方法信息


            String className = serializedLambda.getImplClass();
            // Lambda实现所在的类名（内部格式，用/分隔）
            // 例如: "com/example/MyClass"

            String methodName = serializedLambda.getImplMethodName();
            // Lambda实际调用的方法名
            // 例如: "lambda$main$0"（编译器生成的方法名）
            // 或者: "<init>"（方法引用指向构造函数时）
            // 或者: "myMethod"（方法引用指向具名方法时）

            String methodSig = serializedLambda.getImplMethodSignature();
            // 方法的JVM描述符（包含参数类型和返回类型）
            // 例如: "(Ljava/lang/String;)Ljava/lang/Integer;"
            // 用于在同名方法中精确匹配（方法重载时区分）

            //  TODO-3 : 加载Lambda实现所在的类
            Class<?> implClass = Class.forName(
                            className.replace('/', '.'),   // ↑ 将/替换为.，转换为Java类名格式
                            true,
                            Thread.currentThread().getContextClassLoader());

            // TODO-4 : 查找具体的方法或构造函数

            if (methodName.equals("<init>")) {
                // 情况A: Lambda是构造函数引用
                // 例如: String::new

                Constructor<?>[] constructors = implClass.getDeclaredConstructors();

                for (Constructor<?> constructor : constructors) {
                    if (getConstructorDescriptor(constructor).equals(methodSig)) {
                        return new LambdaExecutable(constructor);    // 通过方法描述符精确匹配构造函数
                    }
                }
            }
            else {
                // 情况B: Lambda是普通方法引用或Lambda表达式
                // 例如: String::length 或 x -> x.length()

                List<Method> methods = getAllDeclaredMethods(implClass);   // 获取类的所有方法（包括继承的）

                for (Method method : methods) {
                    // 获取调用的方法
                    if (method.getName().equals(methodName) && getMethodDescriptor(method).equals(methodSig)) {
                        return new LambdaExecutable(method);
                    }
                }
            }
            throw new TypeExtractionException("No lambda method found.");
        } catch (Exception e) {
            throw new TypeExtractionException("Could not extract lambda method out of function: " + e.getClass().getSimpleName() + " - " + e.getMessage(), e);
        }
    }

    /**
     * Extracts type from given index from lambda. It supports nested types.
     *
     * @param baseClass SAM function that the lambda implements
     * @param exec lambda function to extract the type from
     * @param lambdaTypeArgumentIndices position of type to extract in type hierarchy
     * @param paramLen count of total parameters of the lambda (including closure parameters)
     * @param baseParametersLen count of lambda interface parameters (without closure parameters)
     * @return extracted type
     */
    public static Type extractTypeFromLambda(
            Class<?> baseClass,
            LambdaExecutable exec,
            int[] lambdaTypeArgumentIndices,
            int paramLen,
            int baseParametersLen) {
        Type output =
                exec.getParameterTypes()[
                        paramLen - baseParametersLen + lambdaTypeArgumentIndices[0]];
        for (int i = 1; i < lambdaTypeArgumentIndices.length; i++) {
            validateLambdaType(baseClass, output);
            output = extractTypeArgument(output, lambdaTypeArgumentIndices[i]);
        }
        validateLambdaType(baseClass, output);
        return output;
    }

    /**
     * This method extracts the n-th type argument from the given type. An InvalidTypesException is
     * thrown if the type does not have any type arguments or if the index exceeds the number of
     * type arguments.
     *
     * @param t Type to extract the type arguments from
     * @param index Index of the type argument to extract
     * @return The extracted type argument
     * @throws InvalidTypesException if the given type does not have any type arguments or if the
     *     index exceeds the number of type arguments.
     */
    public static Type extractTypeArgument(Type t, int index) throws InvalidTypesException {
        if (t instanceof ParameterizedType) {
            Type[] actualTypeArguments = ((ParameterizedType) t).getActualTypeArguments();

            if (index < 0 || index >= actualTypeArguments.length) {
                throw new InvalidTypesException(
                        "Cannot extract the type argument with index "
                                + index
                                + " because the type has only "
                                + actualTypeArguments.length
                                + " type arguments.");
            } else {
                return actualTypeArguments[index];
            }
        } else {
            throw new InvalidTypesException(
                    "The given type " + t + " is not a parameterized type.");
        }
    }

    /**
     * Extracts a Single Abstract Method (SAM) as defined in Java Specification (4.3.2. The Class
     * Object, 9.8 Functional Interfaces, 9.4.3 Interface Method Body) from given class.
     *
     * @param baseClass a class that is a FunctionalInterface to retrieve a SAM from
     * @throws InvalidTypesException if the given class does not implement FunctionalInterface
     * @return single abstract method of the given class
     */
    public static Method getSingleAbstractMethod(Class<?> baseClass) {

        if (!baseClass.isInterface()) {
            throw new InvalidTypesException(
                    "Given class: " + baseClass + "is not a FunctionalInterface.");
        }

        Method sam = null;
        for (Method method : baseClass.getMethods()) {
            if (Modifier.isAbstract(method.getModifiers())) {
                if (sam == null) {
                    sam = method;
                } else {
                    throw new InvalidTypesException(
                            "Given class: " + baseClass + " is not a FunctionalInterface. It has more than one abstract method.");
                }
            }
        }

        if (sam == null) {
            throw new InvalidTypesException(
                    "Given class: "
                            + baseClass
                            + " is not a FunctionalInterface. It does not have any abstract methods.");
        }

        return sam;
    }

    /** Returns all declared methods of a class including methods of superclasses. */
    public static List<Method> getAllDeclaredMethods(Class<?> clazz) {
        List<Method> result = new ArrayList<>();
        while (clazz != null) {
            Method[] methods = clazz.getDeclaredMethods();
            Collections.addAll(result, methods);
            clazz = clazz.getSuperclass();
        }
        return result;
    }

    /** Convert ParameterizedType or Class to a Class. */
    @SuppressWarnings("unchecked")
    public static <T> Class<T> typeToClass(Type t) {
        if (t instanceof Class) {
            return (Class<T>) t;
        } else if (t instanceof ParameterizedType) {
            return ((Class<T>) ((ParameterizedType) t).getRawType());
        }
        throw new IllegalArgumentException("Cannot convert type to class");
    }

    /**
     * Checks if a type can be converted to a Class. This is true for ParameterizedType and Class.
     */
    public static boolean isClassType(Type t) {
        return t instanceof Class<?> || t instanceof ParameterizedType;
    }

    /** Checks whether two types are type variables describing the same. */
    public static boolean sameTypeVars(Type t1, Type t2) {
        return t1 instanceof TypeVariable
                && t2 instanceof TypeVariable
                && ((TypeVariable<?>) t1).getName().equals(((TypeVariable<?>) t2).getName())
                && ((TypeVariable<?>) t1)
                        .getGenericDeclaration()
                        .equals(((TypeVariable<?>) t2).getGenericDeclaration());
    }

    /**
     * Traverses the type hierarchy of a type up until a certain stop class is found.
     *
     * @param t type for which a hierarchy need to be created
     * @return type of the immediate child of the stop class
     */
    public static Type getTypeHierarchy(List<Type> typeHierarchy, Type t, Class<?> stopAtClass) {
        while (!(isClassType(t) && typeToClass(t).equals(stopAtClass))) {
            typeHierarchy.add(t);
            t = typeToClass(t).getGenericSuperclass();

            if (t == null) {
                break;
            }
        }
        return t;
    }

    /**
     * Returns true if the given class has a superclass of given name.
     *
     * @param clazz class to be analyzed
     * @param superClassName class name of the super class
     */
    public static boolean hasSuperclass(Class<?> clazz, String superClassName) {
        List<Type> hierarchy = new ArrayList<>();
        getTypeHierarchy(hierarchy, clazz, Object.class);
        for (Type t : hierarchy) {
            if (isClassType(t) && typeToClass(t).getName().equals(superClassName)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns the raw class of both parameterized types and generic arrays. Returns
     * java.lang.Object for all other types.
     */
    public static Class<?> getRawClass(Type t) {
        if (isClassType(t)) {
            return typeToClass(t);
        } else if (t instanceof GenericArrayType) {
            Type component = ((GenericArrayType) t).getGenericComponentType();
            return Array.newInstance(getRawClass(component), 0).getClass();
        }
        return Object.class;
    }

    /**
     * Checks whether the given type has the generic parameters declared in the class definition.
     *
     * @param t type to be validated
     */
    public static void validateLambdaType(Class<?> baseClass, Type t) {
        if (!(t instanceof Class)) {  // 不是 Object 类型
            return;
        }


        final Class<?> clazz = (Class<?>) t;

        // 返回 这个类自身声明的泛型类型参数列表
        if (clazz.getTypeParameters().length > 0) {
            throw new InvalidTypesException(
                    "The generic type parameters of '"
                            + clazz.getSimpleName()
                            + "' are missing. "
                            + "In many cases lambda methods don't provide enough information for automatic type extraction when Java generics are involved. "
                            + "An easy workaround is to use an (anonymous) class instead that implements the '"
                            + baseClass.getName()
                            + "' interface. "
                            + "Otherwise the type has to be specified explicitly using type information.");
        }
    }

    /**
     * Will return true if the type of the given generic class type matches clazz.
     *
     * @param clazz The generic class to check against
     * @param type The type to be checked
     */
    public static boolean isGenericOfClass(Class<?> clazz, Type type) {
        Optional<ParameterizedType> parameterized = getParameterizedType(type);
        return clazz.equals(type)
                || parameterized.isPresent() && clazz.equals(parameterized.get().getRawType());
    }

    /**
     * Returns an optional of a ParameterizedType, if that's what the type is.
     *
     * @param type The type to check
     * @return optional which is present if the type is a ParameterizedType
     */
    public static Optional<ParameterizedType> getParameterizedType(Type type) {
        return Optional.of(type)
                .filter(p -> p instanceof ParameterizedType)
                .map(ParameterizedType.class::cast);
    }
}
