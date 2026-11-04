/*
 * Copyright DataStax, Inc.
 *
 * Please see the included license file for details.
 */

package com.datastax.bdp.tools;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.Arrays;
import java.util.Optional;

import com.google.inject.AbstractModule;

import com.datastax.bdp.DseClientModule;
import com.datastax.bdp.config.YamlClientConfiguration;
import com.datastax.bdp.ioc.DseInjector;
import com.datastax.bdp.server.DseDaemon;
import com.datastax.bdp.util.LoggingUtil;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.utils.JavaVersionDependent;

import static com.datastax.bdp.config.DetachedClientConfigurationFactory.CLIENT_CONFIGURATION_IMPL;

/**
 * Wraps C* shell tools, and performs the DSE C* environment modifications prior to executing them.
 * The first arg is interpreted as the classname to wrap, and the rest of the arguments are then passed
 * into the tool's `main` method after the DSE components are initialized.
 *
 * To use with C* tools, just add the full class name (com.datastax.bdp.tools.ShellToolWrapper)
 * before the class name of the C* tool class to be wrapped.
 *
 * Tools can either just implement the {@code public static void main(String[] args)} or both
 * {@code public static Object init(String[] args)} <em>and</em>
 * {@code public static void run(Object valueFromInit)}. The latter allows the tool to setup
 * {@link org.apache.cassandra.config.DatabaseDescriptor} in a custom way, which is currently only
 * {@link org.apache.cassandra.tools.StandaloneRegrader}.
 *
 * The chain of functions in this class is:
 * <ol>
 *     <li>{@link DseInjector#setModule(AbstractModule) DseInjector.setModule(}{@link DseClientModule new DseClientModule())}</li>
 *     <li>Call {@code public static Object init(String[] args)} from the tool class, if present</li>
 *     <li>{@link DseDaemon#initDseToolMode() DseDaemon.initDseToolMode()}, which </li>
 *     <li>Call {@code public static void run(Object valueFromInit)}, if the init-method is present (fails otherwise)
 *         and returns</li>
 *     <li>If the init/run-methods are not implemented, call the tool class' {@code public static void main(String[] args)}</li>
 * </ol>
 */
public class ShellToolWrapper
{
    static
    {
        JavaVersionDependent.preventIllegalAccessWarnings();
    }

    private static boolean willGenerateHelp(String[] args)
    {
        // all commands for which ShellToolWrapper are requiring at least one argument, so we don't need to initialize
        // configuration checks, etc. (but many of the shell scripts are adding the additional parameters, so this
        // check may not work for all of the commands).
        if (args.length == 1)
        {
            return true;
        }

        for (int i = args.length - 1; i > 0 ; i--)
        {
            String arg = args[i];
            if ("-h".equals(arg) || "--help".equals(arg))
                return true;
        }
        return false;
    }

    public static void main(String[] args) throws Exception
    {
        ShellToolWrapper.execute(args);

        /* If the wrapped tool's main method completes normally, force the JVM to terminate to avoid
         * any lingering resources (e.g. driver connection pool) from hanging the process
         */
        System.exit(0);
    }

    static void execute(String[] args) throws Exception
    {
        if (args.length < 1)
        {
            throw new IllegalArgumentException("at least one argument (wrapped class name) required");
        }

        /* Tools should not default to using InternalClientConfiguration, so deliberately use
         * YamlClientConfiguration class.
         * Unfortunately, can't do a conditional set here (only set if it's not already set)
         * because DseDaemon static initializer has already done that.
         */
        System.setProperty(CLIENT_CONFIGURATION_IMPL, YamlClientConfiguration.class.getName());

        LoggingUtil.initLoggerAsync();

        String[] newArgs = Arrays.copyOfRange(args, 1, args.length);

        Class<?> toolClass;
        try
        {
            toolClass = Class.forName(args[0]);
        }
        catch (ExceptionInInitializerError e)
        {
            // ExceptionInInitializerError is not informative to the user, attempt to remove it
            Throwable cause = e.getCause();
            if (cause instanceof Exception)
            {
                throw (Exception) cause;
            }
            else
            {
                throw e;
            }
        }

        DseInjector.setModule(new DseClientModule());

        // A tool class can implement two alternative approaches:
        // - Implement two methods
        //   'public static Object init(String[] args)' and
        //   'public static void run(Object options)'
        //   'Object' can be replaced with any non-primitive type.
        // - Or just implement 'public static void main(String[] args)'.
        //
        // Using init()+run() is necessary, if the tool has to do non-standard stuff before the call to
        // DseDaemon.initDseToolMode() like initializing DatabaseDescriptor in a special way.

        Object handback = null;
        Method initMethod = null;
        try
        {
            initMethod = toolClass.getMethod("init", String[].class);
            handback = initMethod.invoke(null, (Object) newArgs);
        }
        catch (NoSuchMethodException e)
        {
            // just ignore
        }

        try
        {
            DseDaemon.initDseToolMode();
        }
        catch (ConfigurationException e)
        {
            System.err.printf("WARNING: %s%n", e.getMessage());
            System.err.printf("NOTE: DSE tools should be run by a user with permissions to operate on DSE data " +
                    "directories (for example the user that DSE runs as, which is typically 'cassandra').%n");
            if (!willGenerateHelp(args))
            {
                throw e;
            }
        }

        // Find and invoke run method, if present. Otherwise invoke the main()-method
        //      public static void run(Object parameter);
        Optional<Method> runMethod = Arrays.stream(toolClass.getMethods())
                                           .filter(m -> m.getName().equals("run"))
                                           .filter(m -> Modifier.isStatic(m.getModifiers()) && Modifier.isPublic(m.getModifiers()))
                                           .filter(m -> m.getReturnType().equals(void.class))
                                           .filter(m -> m.getParameterCount() == 1)
                                           .filter(m -> !m.getParameterTypes()[0].isPrimitive())
                                           .findFirst();
        if (runMethod.isPresent())
        {
            if (initMethod == null)
                throw new RuntimeException("A tool that implements 'public static void run(Object parameter)' must also implement 'public static Object init(String args[])'");
            runMethod.get().invoke(null, handback);
            return;
        }
        else if (initMethod != null)
        {
            throw new RuntimeException("A tool that implements 'public static Object init(String args[])' must also implement 'public static void run(Object parameter)'");
        }

        Method mainMethod = toolClass.getMethod("main", String[].class);
        mainMethod.invoke(null, (Object) newArgs);
    }
}
